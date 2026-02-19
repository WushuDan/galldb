use gall::prelude::*;
use proptest::prelude::*;

proptest! {
    #[test]
    fn prop_no_compression_roundtrip(data in proptest::collection::vec(any::<u8>(), 0..4096)) {
        let provider = NoCompression;
        let compressed = provider.compress(&data).unwrap();
        let decompressed = provider.decompress(&compressed).unwrap();
        prop_assert_eq!(decompressed, data);
    }

    #[test]
    #[cfg(feature = "compression")]
    fn prop_gzip_roundtrip(data in proptest::collection::vec(any::<u8>(), 0..4096)) {
        let provider = GzipProvider::default_level();
        let compressed = provider.compress(&data).unwrap();
        let decompressed = provider.decompress(&compressed).unwrap();
        prop_assert_eq!(decompressed, data);
    }

    #[test]
    #[cfg(feature = "brotli-compression")]
    fn prop_brotli_roundtrip(data in proptest::collection::vec(any::<u8>(), 0..4096)) {
        let provider = BrotliProvider::default_level();
        let compressed = provider.compress(&data).unwrap();
        let decompressed = provider.decompress(&compressed).unwrap();
        prop_assert_eq!(decompressed, data);
    }

    #[test]
    #[cfg(feature = "encryption")]
    fn prop_aes_gcm_roundtrip(data in proptest::collection::vec(any::<u8>(), 0..4096)) {
        let provider = AesGcmProvider::from_key([0x42; 32]);
        let encrypted = provider.encrypt(&data).unwrap();
        let decrypted = provider.decrypt(&encrypted).unwrap();
        prop_assert_eq!(decrypted, data);
    }

    #[test]
    #[cfg(all(feature = "compression", feature = "encryption"))]
    fn prop_compress_then_encrypt_roundtrip(data in proptest::collection::vec(any::<u8>(), 0..4096)) {
        let compressor = GzipProvider::default_level();
        let encryptor = AesGcmProvider::from_key([0x42; 32]);

        let compressed = compressor.compress(&data).unwrap();
        let encrypted = encryptor.encrypt(&compressed).unwrap();
        let decrypted = encryptor.decrypt(&encrypted).unwrap();
        let decompressed = compressor.decompress(&decrypted).unwrap();
        prop_assert_eq!(decompressed, data);
    }

    #[test]
    fn prop_serializer_json_roundtrip(id in "[a-z]{1,20}", email in "[a-z0-9@.]{1,50}") {
        #[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
        struct TestUser { id: String, email: String }

        let ser = SerializerKind::Json;
        let user = TestUser { id, email };
        let bytes = ser.serialize(&user).unwrap();
        let got: TestUser = ser.deserialize(&bytes).unwrap();
        prop_assert_eq!(got, user);
    }

    #[test]
    fn prop_suffix_root_roundtrip(data in proptest::collection::vec(any::<u8>(), 0..4096)) {
        let suffix = b"::test_suffix".to_vec();
        let root = SuffixRoot::new("test", 100, suffix);
        let mut ctx = RootCtx::default();
        let stashed = root.on_stash(data.clone(), &mut ctx).unwrap();
        let cracked = root.on_crack(stashed, &mut ctx).unwrap();
        prop_assert_eq!(cracked, data);
    }
}
