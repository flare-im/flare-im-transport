//! 传输密钥没有注入时必须失败关闭，不能回退到任何内置密钥。
//!
//! 密钥槽是进程级全局状态，所以全部断言放在同一个用例里，避免并行用例互相改写。

use flare_im_transport::platform::{
    AES256_KEY_LEN, clear_runtime_encryption_key, register_aes256_encryption,
    resolve_encryption_key_bytes, set_runtime_encryption_key,
};

#[test]
fn missing_key_fails_closed_and_injected_key_is_used() {
    if std::env::var_os("ENCRYPTION_KEY").is_some() {
        // 环境变量是第二来源；配了它就测不到“没有密钥”的分支。
        return;
    }

    clear_runtime_encryption_key();
    assert!(resolve_encryption_key_bytes().is_empty());
    assert!(register_aes256_encryption().is_err());

    let key = vec![7u8; AES256_KEY_LEN];
    set_runtime_encryption_key(key.clone()).expect("32-byte key is accepted");
    assert_eq!(resolve_encryption_key_bytes(), key);
    register_aes256_encryption().expect("injected key registers");

    clear_runtime_encryption_key();
}
