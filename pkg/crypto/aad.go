// Package crypto 提供使用独立显式密钥和附加认证数据的加密原语。
package crypto

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"errors"
)

func explicitAEAD(key []byte) (cipher.AEAD, error) {
	if len(key) != 32 {
		return nil, errors.New("AES-256 key must contain 32 bytes")
	}
	b, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(b)
}

// EncryptAAD 使用显式32字节密钥和AAD加密，返回随机nonce及密文，不使用全局默认密钥。
func EncryptAAD(key, plaintext, aad []byte) ([]byte, error) {
	a, err := explicitAEAD(key)
	if err != nil {
		return nil, err
	}
	nonce := make([]byte, a.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return nil, errors.New("nonce generation failed")
	}
	return a.Seal(nonce, nonce, plaintext, aad), nil
}

// DecryptAAD 仅在密钥、AAD和认证标签全部匹配时返回明文，拒绝历史明文回退。
func DecryptAAD(key, ciphertext, aad []byte) ([]byte, error) {
	a, err := explicitAEAD(key)
	if err != nil {
		return nil, err
	}
	if len(ciphertext) < a.NonceSize()+a.Overhead() {
		return nil, errors.New("invalid authenticated ciphertext")
	}
	p, err := a.Open(nil, ciphertext[:a.NonceSize()], ciphertext[a.NonceSize():], aad)
	if err != nil {
		return nil, errors.New("cipher authentication failed")
	}
	return p, nil
}
