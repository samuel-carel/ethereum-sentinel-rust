use aes::{Aes128, Aes256};
use anyhow::{Context, Result};
use ctr::cipher::{KeyIvInit, StreamCipher};
use hmac::{Hmac, Mac};
use secp256k1::{Message, PublicKey, SecretKey};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use tiny_keccak::{Hasher, Keccak};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};

type Aes128Ctr = ctr::Ctr128BE<Aes128>;
type Aes256Ctr = ctr::Ctr128BE<Aes256>;
type HmacSha256 = Hmac<Sha256>;
const ECIES_OVERHEAD: usize = 65 + 16 + 32;
const MAX_RLPX_FRAME_SIZE: usize = 0xFF_FFFF;

pub fn keccak256(data: &[u8]) -> [u8; 32] {
    let mut out = [0u8; 32];
    let mut keccak = Keccak::v256();
    keccak.update(data);
    keccak.finalize(&mut out);
    out
}

fn public_key_id(key: &PublicKey) -> [u8; 64] {
    let serialized = key.serialize_uncompressed();
    let mut id = [0u8; 64];
    id.copy_from_slice(&serialized[1..]);
    id
}

fn ecdh_x(public_key: &PublicKey, secret_key: &SecretKey) -> [u8; 32] {
    let point = secp256k1::ecdh::shared_secret_point(public_key, secret_key);
    point[..32]
        .try_into()
        .expect("secp256k1 x-coordinate is 32 bytes")
}

fn concat_kdf(z: &[u8], s1: &[u8], length: usize) -> Vec<u8> {
    let mut output = Vec::with_capacity(length);
    let mut counter = 1u32;
    while output.len() < length {
        let mut sha = Sha256::new();
        sha.update(counter.to_be_bytes());
        sha.update(z);
        sha.update(s1);
        output.extend_from_slice(&sha.finalize());
        counter += 1;
    }
    output.truncate(length);
    output
}

fn hmac256(key: &[u8], data: &[u8]) -> [u8; 32] {
    let mut mac = <HmacSha256 as Mac>::new_from_slice(key).expect("HMAC key length is valid");
    mac.update(data);
    let result = mac.finalize().into_bytes();
    let mut out = [0u8; 32];
    out.copy_from_slice(&result);
    out
}

fn xor32(a: &[u8; 32], b: &[u8; 32]) -> [u8; 32] {
    let mut out = [0u8; 32];
    for i in 0..32 {
        out[i] = a[i] ^ b[i];
    }
    out
}

fn ecies_keys(z: &[u8], s1: &[u8]) -> ([u8; 16], [u8; 32]) {
    let material = concat_kdf(z, s1, 32);
    let encryption_key: [u8; 16] = material[..16].try_into().expect("AES-128 key length");
    let mac_key = Sha256::digest(&material[16..]);
    (encryption_key, mac_key.into())
}

fn ecies_encrypt<C: secp256k1::Signing>(
    secp: &secp256k1::Secp256k1<C>,
    recipient: &PublicKey,
    plaintext: &[u8],
    auth_data: &[u8],
) -> Result<Vec<u8>> {
    let (ephemeral_secret, ephemeral_public) = secp.generate_keypair(&mut rand::thread_rng());
    let shared = ecdh_x(recipient, &ephemeral_secret);
    let (encryption_key, mac_key) = ecies_keys(&shared, &[]);
    let mut iv = [0u8; 16];
    rand::RngCore::fill_bytes(&mut rand::thread_rng(), &mut iv);

    let mut ciphertext = plaintext.to_vec();
    Aes128Ctr::new_from_slices(&encryption_key, &iv)
        .expect("valid AES-128 key and IV")
        .apply_keystream(&mut ciphertext);

    let mut authenticated = Vec::with_capacity(iv.len() + ciphertext.len() + auth_data.len());
    authenticated.extend_from_slice(&iv);
    authenticated.extend_from_slice(&ciphertext);
    authenticated.extend_from_slice(auth_data);
    let tag = hmac256(&mac_key, &authenticated);

    let mut packet = Vec::with_capacity(ECIES_OVERHEAD + ciphertext.len());
    packet.extend_from_slice(&ephemeral_public.serialize_uncompressed());
    packet.extend_from_slice(&iv);
    packet.extend_from_slice(&ciphertext);
    packet.extend_from_slice(&tag);
    Ok(packet)
}

fn ecies_decrypt(recipient_secret: &SecretKey, packet: &[u8], auth_data: &[u8]) -> Result<Vec<u8>> {
    anyhow::ensure!(packet.len() > ECIES_OVERHEAD, "ECIES packet is too short");
    let ephemeral_public =
        PublicKey::from_slice(&packet[..65]).context("invalid ECIES ephemeral public key")?;
    let iv = &packet[65..81];
    let ciphertext_end = packet.len() - 32;
    let ciphertext = &packet[81..ciphertext_end];
    let tag = &packet[ciphertext_end..];

    let shared = ecdh_x(&ephemeral_public, recipient_secret);
    let (encryption_key, mac_key) = ecies_keys(&shared, &[]);
    let mut authenticated = Vec::with_capacity(iv.len() + ciphertext.len() + auth_data.len());
    authenticated.extend_from_slice(iv);
    authenticated.extend_from_slice(ciphertext);
    authenticated.extend_from_slice(auth_data);
    let expected_tag = hmac256(&mac_key, &authenticated);
    anyhow::ensure!(
        bool::from(tag.ct_eq(expected_tag.as_slice())),
        "ECIES authentication tag mismatch"
    );

    let mut plaintext = ciphertext.to_vec();
    Aes128Ctr::new_from_slices(&encryption_key, iv)
        .expect("valid AES-128 key and IV")
        .apply_keystream(&mut plaintext);
    Ok(plaintext)
}

fn encode_auth(
    signature: &[u8; 65],
    initiator_id: &[u8; 64],
    nonce: &[u8; 32],
    padding: &[u8],
) -> Vec<u8> {
    let mut auth = rlp::RlpStream::new_list(5);
    auth.append(&signature.as_slice());
    auth.append(&initiator_id.as_slice());
    auth.append(&nonce.as_slice());
    auth.append(&4u8);
    auth.append(&padding);
    auth.out().to_vec()
}

struct FrameMac {
    secret: [u8; 32],
    state: Keccak,
}

impl FrameMac {
    fn new(secret: [u8; 32]) -> Self {
        Self {
            secret,
            state: Keccak::v256(),
        }
    }

    fn update(&mut self, data: &[u8]) {
        self.state.update(data);
    }

    fn digest(&self) -> [u8; 16] {
        let state = self.state.clone();
        let mut full = [0u8; 32];
        state.finalize(&mut full);
        let mut digest = [0u8; 16];
        digest.copy_from_slice(&full[..16]);
        digest
    }

    fn update_header(&mut self, encrypted_header: &[u8]) {
        let aes = Aes256::new_from_slice(&self.secret).expect("AES key length");
        use aes::cipher::{BlockEncrypt, KeyInit};
        let mut block = *aes::cipher::Block::<Aes256>::from_slice(&self.digest());
        aes.encrypt_block(&mut block);
        for i in 0..16 {
            block[i] ^= encrypted_header[i];
        }
        self.state.update(&block);
    }

    fn update_body(&mut self, encrypted_body: &[u8]) {
        self.state.update(encrypted_body);
        let previous = self.digest();
        let aes = Aes256::new_from_slice(&self.secret).expect("AES key length");
        use aes::cipher::{BlockEncrypt, KeyInit};
        let mut block = *aes::cipher::Block::<Aes256>::from_slice(&previous);
        aes.encrypt_block(&mut block);
        for i in 0..16 {
            block[i] ^= previous[i];
        }
        self.state.update(&block);
    }
}

pub(crate) struct RlpxClient {
    stream: TcpStream,
    local_id: [u8; 64],
    ingress_aes: Aes256Ctr,
    egress_aes: Aes256Ctr,
    ingress_mac: FrameMac,
    egress_mac: FrameMac,
}

impl RlpxClient {
    pub(crate) async fn connect(
        endpoint: std::net::SocketAddr,
        remote_id: &[u8; 64],
    ) -> Result<Self> {
        let mut stream = TcpStream::connect(endpoint)
            .await
            .with_context(|| format!("TCP connection to {endpoint} failed"))?;

        let secp = secp256k1::Secp256k1::signing_only();
        let (initiator_secret, initiator_public) = secp.generate_keypair(&mut rand::thread_rng());
        let (ephemeral_secret, _) = secp.generate_keypair(&mut rand::thread_rng());
        let mut nonce = [0u8; 32];
        rand::RngCore::fill_bytes(&mut rand::thread_rng(), &mut nonce);

        let mut remote_pub_bytes = [0u8; 65];
        remote_pub_bytes[0] = 4;
        remote_pub_bytes[1..].copy_from_slice(remote_id);
        let remote_public = PublicKey::from_slice(&remote_pub_bytes)
            .context("remote node ID is not a valid secp256k1 public key")?;

        let x = ecdh_x(&remote_public, &initiator_secret);
        let signed = xor32(&x, &nonce);
        let message = Message::from_digest_slice(&signed).context("invalid signature digest")?;
        let signature = secp.sign_ecdsa_recoverable(&message, &ephemeral_secret);
        let (recovery_id, compact) = signature.serialize_compact();

        let initiator_id = public_key_id(&initiator_public);
        let mut sig = Vec::with_capacity(65);
        sig.extend_from_slice(&compact);
        sig.push(i32::from(recovery_id) as u8);
        let mut padding = vec![0u8; rand::Rng::gen_range(&mut rand::thread_rng(), 100..200)];
        rand::RngCore::fill_bytes(&mut rand::thread_rng(), &mut padding);
        let signature: [u8; 65] = sig.try_into().expect("65-byte ECDSA signature");
        let auth = encode_auth(&signature, &initiator_id, &nonce, &padding);

        let packet_size = u16::try_from(auth.len() + ECIES_OVERHEAD)
            .context("RLPx AUTH packet exceeds the EIP-8 size field")?;
        let prefix = packet_size.to_be_bytes();
        let mut packet = Vec::with_capacity(2 + packet_size as usize);
        packet.extend_from_slice(&prefix);
        packet.extend_from_slice(&ecies_encrypt(&secp, &remote_public, &auth, &prefix)?);
        stream
            .write_all(&packet)
            .await
            .context("sending RLPx AUTH")?;

        let mut ack_prefix = [0u8; 2];
        stream
            .read_exact(&mut ack_prefix)
            .await
            .context("reading RLPx ACK size")?;
        let ack_size = u16::from_be_bytes(ack_prefix) as usize;
        anyhow::ensure!(
            (ECIES_OVERHEAD + 1..=2048).contains(&ack_size),
            "invalid RLPx ACK size: {ack_size}"
        );
        let mut ack_packet = vec![0u8; ack_size];
        stream
            .read_exact(&mut ack_packet)
            .await
            .context("reading RLPx ACK")?;
        let ack_plain = ecies_decrypt(&initiator_secret, &ack_packet, &ack_prefix)?;
        let ack_rlp = rlp::Rlp::new(&ack_plain);
        anyhow::ensure!(ack_rlp.is_list(), "RLPx ACK body is not an RLP list");
        anyhow::ensure!(
            ack_rlp.item_count()? >= 3,
            "RLPx ACK body has too few fields"
        );
        let remote_ephemeral_id: [u8; 64] = ack_rlp
            .val_at::<Vec<u8>>(0)?
            .try_into()
            .map_err(|_| anyhow::anyhow!("invalid RLPx ACK ephemeral public key"))?;
        let remote_nonce: [u8; 32] = ack_rlp
            .val_at::<Vec<u8>>(1)?
            .try_into()
            .map_err(|_| anyhow::anyhow!("invalid RLPx ACK nonce"))?;
        let mut remote_ephemeral = [0u8; 65];
        remote_ephemeral[0] = 4;
        remote_ephemeral[1..].copy_from_slice(&remote_ephemeral_id);
        let remote_ephemeral_public =
            PublicKey::from_slice(&remote_ephemeral).context("invalid remote ephemeral key")?;

        // The returned transport state is initialized only after ECIES AUTH and ACK validate.
        // The RLPx frame state is derived using raw ECDH x-coordinates, per the wire spec.
        let eph_shared = ecdh_x(&remote_ephemeral_public, &ephemeral_secret);
        let mut nonce_hash = Keccak::v256();
        nonce_hash.update(&remote_nonce);
        nonce_hash.update(&nonce);
        let mut h_nonce = [0u8; 32];
        nonce_hash.finalize(&mut h_nonce);
        let mut shared_input = [0u8; 64];
        shared_input[..32].copy_from_slice(&eph_shared);
        shared_input[32..].copy_from_slice(&h_nonce);
        let shared_secret = keccak256(&shared_input);
        let mut aes_input = [0u8; 64];
        aes_input[..32].copy_from_slice(&eph_shared);
        aes_input[32..].copy_from_slice(&shared_secret);
        let aes_secret = keccak256(&aes_input);
        let mut mac_input = [0u8; 64];
        mac_input[..32].copy_from_slice(&eph_shared);
        mac_input[32..].copy_from_slice(&aes_secret);
        let mac_secret = keccak256(&mac_input);

        let ingress_aes = Aes256Ctr::new_from_slices(&aes_secret, &[0u8; 16]).expect("AES key");
        let egress_aes = Aes256Ctr::new_from_slices(&aes_secret, &[0u8; 16]).expect("AES key");
        let mut ingress_mac = FrameMac::new(mac_secret);
        let mut egress_mac = FrameMac::new(mac_secret);
        ingress_mac.update(&xor32(&mac_secret, &nonce));
        ingress_mac.update(&ack_prefix);
        ingress_mac.update(&ack_packet);
        egress_mac.update(&xor32(&mac_secret, &remote_nonce));
        egress_mac.update(&prefix);
        egress_mac.update(&packet[2..]);

        Ok(Self {
            stream,
            local_id: initiator_id,
            ingress_aes,
            egress_aes,
            ingress_mac,
            egress_mac,
        })
    }

    pub(crate) fn local_id(&self) -> &[u8; 64] {
        &self.local_id
    }

    pub(crate) async fn send(&mut self, payload: &[u8]) -> Result<()> {
        anyhow::ensure!(
            !payload.is_empty() && payload.len() <= MAX_RLPX_FRAME_SIZE,
            "RLPx frame payload length {} is outside 1..={MAX_RLPX_FRAME_SIZE}",
            payload.len()
        );
        let mut header_plain = [0u8; 16];
        let payload_len = u32::try_from(payload.len()).context("RLPx frame payload too large")?;
        header_plain[..3].copy_from_slice(&payload_len.to_be_bytes()[1..]);
        header_plain[3..6].copy_from_slice(&[0xc2, 0x80, 0x80]);
        let mut header_encrypted = header_plain;
        self.egress_aes.apply_keystream(&mut header_encrypted);
        self.egress_mac.update_header(&header_encrypted);
        let header_tag = self.egress_mac.digest();

        let padded_len = (payload.len() + 15) & !15;
        let mut body_plain = vec![0u8; padded_len];
        body_plain[..payload.len()].copy_from_slice(payload);
        let mut body_encrypted = body_plain;
        self.egress_aes.apply_keystream(&mut body_encrypted);
        self.egress_mac.update_body(&body_encrypted);
        let body_tag = self.egress_mac.digest();

        self.stream.write_all(&header_encrypted).await?;
        self.stream.write_all(&header_tag).await?;
        self.stream.write_all(&body_encrypted).await?;
        self.stream.write_all(&body_tag).await?;
        Ok(())
    }

    pub(crate) async fn receive(&mut self) -> Result<Vec<u8>> {
        let mut header = [0u8; 16];
        let mut header_tag = [0u8; 16];
        self.stream
            .read_exact(&mut header)
            .await
            .context("reading RLPx frame header")?;
        self.stream
            .read_exact(&mut header_tag)
            .await
            .context("reading RLPx frame header MAC")?;

        self.ingress_mac.update_header(&header);
        if !bool::from(self.ingress_mac.digest().ct_eq(&header_tag)) {
            anyhow::bail!("RLPx frame header MAC verification failed");
        }
        let mut header_plain = header;
        self.ingress_aes.apply_keystream(&mut header_plain);
        let size = ((header_plain[0] as usize) << 16)
            | ((header_plain[1] as usize) << 8)
            | header_plain[2] as usize;
        anyhow::ensure!(
            (1..=MAX_RLPX_FRAME_SIZE).contains(&size),
            "invalid RLPx frame payload size: {size}"
        );
        anyhow::ensure!(
            header_plain[3..6] == [0xc2, 0x80, 0x80] && header_plain[6..] == [0; 10],
            "invalid RLPx frame header data"
        );
        let padded = (size + 15) & !15;
        let mut body = vec![0u8; padded];
        let mut body_tag = [0u8; 16];
        self.stream
            .read_exact(&mut body)
            .await
            .context("reading RLPx frame body")?;
        self.stream
            .read_exact(&mut body_tag)
            .await
            .context("reading RLPx frame body MAC")?;

        self.ingress_mac.update_body(&body);
        if !bool::from(self.ingress_mac.digest().ct_eq(&body_tag)) {
            anyhow::bail!("RLPx frame body MAC verification failed");
        }
        self.ingress_aes.apply_keystream(&mut body);
        body.truncate(size);
        Ok(body)
    }

    pub(crate) async fn shutdown(&mut self) -> Result<()> {
        self.stream
            .shutdown()
            .await
            .context("shutting down RLPx TCP stream")
    }

    pub(crate) fn into_split(self) -> (RlpxReader, RlpxWriter) {
        let (reader, writer) = self.stream.into_split();
        (
            RlpxReader {
                reader,
                ingress_aes: self.ingress_aes,
                ingress_mac: self.ingress_mac,
            },
            RlpxWriter {
                writer,
                egress_aes: self.egress_aes,
                egress_mac: self.egress_mac,
            },
        )
    }
}

pub(crate) struct RlpxReader {
    reader: OwnedReadHalf,
    ingress_aes: Aes256Ctr,
    ingress_mac: FrameMac,
}

impl RlpxReader {
    pub(crate) async fn receive(&mut self) -> Result<Vec<u8>> {
        let mut header = [0u8; 16];
        let mut header_tag = [0u8; 16];
        self.reader
            .read_exact(&mut header)
            .await
            .context("reading RLPx frame header")?;
        self.reader
            .read_exact(&mut header_tag)
            .await
            .context("reading RLPx frame header MAC")?;

        self.ingress_mac.update_header(&header);
        if !bool::from(self.ingress_mac.digest().ct_eq(&header_tag)) {
            anyhow::bail!("RLPx frame header MAC verification failed");
        }
        let mut header_plain = header;
        self.ingress_aes.apply_keystream(&mut header_plain);
        let size = ((header_plain[0] as usize) << 16)
            | ((header_plain[1] as usize) << 8)
            | header_plain[2] as usize;
        anyhow::ensure!(
            (1..=MAX_RLPX_FRAME_SIZE).contains(&size),
            "invalid RLPx frame payload size: {size}"
        );
        anyhow::ensure!(
            header_plain[3..6] == [0xc2, 0x80, 0x80] && header_plain[6..] == [0; 10],
            "invalid RLPx frame header data"
        );
        let padded = (size + 15) & !15;
        let mut body = vec![0u8; padded];
        let mut body_tag = [0u8; 16];
        self.reader
            .read_exact(&mut body)
            .await
            .context("reading RLPx frame body")?;
        self.reader
            .read_exact(&mut body_tag)
            .await
            .context("reading RLPx frame body MAC")?;

        self.ingress_mac.update_body(&body);
        if !bool::from(self.ingress_mac.digest().ct_eq(&body_tag)) {
            anyhow::bail!("RLPx frame body MAC verification failed");
        }
        self.ingress_aes.apply_keystream(&mut body);
        body.truncate(size);
        Ok(body)
    }
}

pub(crate) struct RlpxWriter {
    writer: OwnedWriteHalf,
    egress_aes: Aes256Ctr,
    egress_mac: FrameMac,
}

impl RlpxWriter {
    pub(crate) async fn send(&mut self, payload: &[u8]) -> Result<()> {
        anyhow::ensure!(
            !payload.is_empty() && payload.len() <= MAX_RLPX_FRAME_SIZE,
            "RLPx frame payload length {} is outside 1..={MAX_RLPX_FRAME_SIZE}",
            payload.len()
        );
        let mut header_plain = [0u8; 16];
        let payload_len = u32::try_from(payload.len()).context("RLPx frame payload too large")?;
        header_plain[..3].copy_from_slice(&payload_len.to_be_bytes()[1..]);
        header_plain[3..6].copy_from_slice(&[0xc2, 0x80, 0x80]);
        let mut header_encrypted = header_plain;
        self.egress_aes.apply_keystream(&mut header_encrypted);
        self.egress_mac.update_header(&header_encrypted);
        let header_tag = self.egress_mac.digest();

        let padded_len = (payload.len() + 15) & !15;
        let mut body_plain = vec![0u8; padded_len];
        body_plain[..payload.len()].copy_from_slice(payload);
        let mut body_encrypted = body_plain;
        self.egress_aes.apply_keystream(&mut body_encrypted);
        self.egress_mac.update_body(&body_encrypted);
        let body_tag = self.egress_mac.digest();

        self.writer.write_all(&header_encrypted).await?;
        self.writer.write_all(&header_tag).await?;
        self.writer.write_all(&body_encrypted).await?;
        self.writer.write_all(&body_tag).await?;
        Ok(())
    }

    pub(crate) async fn shutdown(&mut self) -> Result<()> {
        self.writer
            .shutdown()
            .await
            .context("shutting down RLPx TCP stream")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use secp256k1::Secp256k1;

    #[test]
    fn concat_kdf_matches_geth_sha256_vector() {
        let expected =
            hex::decode("858b192fa2ed4395e2bf88dd8d5770d67dc284ee539f12da8bceaa45d06ebae0")
                .unwrap();
        assert_eq!(concat_kdf(b"input", &[], 32), expected);
    }

    #[test]
    fn ecdh_x_matches_geth_known_vector() {
        let secp = Secp256k1::new();
        let secret_a = SecretKey::from_slice(
            &hex::decode("7ebbc6a8358bc76dd73ebc557056702c8cfc34e5cfcd90eb83af0347575fd2ad")
                .unwrap(),
        )
        .unwrap();
        let secret_b = SecretKey::from_slice(
            &hex::decode("6a3d6396903245bba5837752b9e0348874e72db0c4e11e9c485a81b4ea4353b9")
                .unwrap(),
        )
        .unwrap();
        let public_b = PublicKey::from_secret_key(&secp, &secret_b);
        assert_eq!(
            hex::encode(ecdh_x(&public_b, &secret_a)),
            "167ccc13ac5e8a26b131c3446030c60fbfac6aa8e31149d0869f93626a4cdf62"
        );
    }

    #[test]
    fn auth_is_eip8_rlp_with_version_and_padding() {
        let signature = [1u8; 65];
        let initiator_id = [2u8; 64];
        let nonce = [3u8; 32];
        let padding = [4u8; 100];
        let auth = encode_auth(&signature, &initiator_id, &nonce, &padding);
        let rlp = rlp::Rlp::new(&auth);

        assert!(rlp.is_list());
        assert_eq!(rlp.item_count().unwrap(), 5);
        assert_eq!(rlp.val_at::<Vec<u8>>(0).unwrap(), signature);
        assert_eq!(rlp.val_at::<Vec<u8>>(1).unwrap(), initiator_id);
        assert_eq!(rlp.val_at::<Vec<u8>>(2).unwrap(), nonce);
        assert_eq!(rlp.val_at::<u8>(3).unwrap(), 4);
        assert_eq!(rlp.val_at::<Vec<u8>>(4).unwrap(), padding);
    }

    #[test]
    fn ecies_auth_data_is_authenticated_and_ciphertext_decrypts() {
        let secp = Secp256k1::new();
        let (recipient_secret, recipient_public) = secp.generate_keypair(&mut rand::thread_rng());
        let prefix = [0x01, 0x2c];
        let plaintext = b"RLPx ECIES interoperability check";
        let packet = ecies_encrypt(&secp, &recipient_public, plaintext, &prefix).unwrap();
        assert_eq!(packet.len(), ECIES_OVERHEAD + plaintext.len());
        assert_eq!(
            ecies_decrypt(&recipient_secret, &packet, &prefix).unwrap(),
            plaintext
        );
        assert!(ecies_decrypt(&recipient_secret, &packet, &[0x01, 0x2d]).is_err());
    }

    #[test]
    fn frame_mac_uses_incremental_keccak_state() {
        let mut mac = FrameMac::new([0x42; 32]);
        mac.update(b"auth seed");
        let expected = keccak256(b"auth seed");
        assert_eq!(mac.digest(), expected[..16]);
        mac.update(b"next frame");
        let expected = keccak256(b"auth seednext frame");
        assert_eq!(mac.digest(), expected[..16]);
    }
}
