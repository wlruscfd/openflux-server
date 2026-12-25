package script

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/ecdh"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"

	"github.com/dop251/goja"
)

func registerSessionCrypto(vm *goja.Runtime, c *goja.Object) {
	check := func(err error) {
		if err != nil {
			panic(vm.NewGoError(err))
		}
	}
	arg := func(call goja.FunctionCall) []byte { b, err := bytesArg(vm, call.Argument(0)); check(err); return b }
	c.Set("newP256", func() *goja.Object {
		priv, err := ecdh.P256().GenerateKey(rand.Reader)
		check(err)
		pair := vm.NewObject()
		pair.Set("publicKey", vm.NewArrayBuffer(priv.PublicKey().Bytes()))
		pair.Set("deriveAESGCM", func(call goja.FunctionCall) goja.Value {
			peer, err := ecdh.P256().NewPublicKey(arg(call))
			check(err)
			secret, err := priv.ECDH(peer)
			check(err)
			key, err := hkdf.Key(sha256.New, secret, nil, "", 32)
			check(err)
			block, err := aes.NewCipher(key)
			check(err)
			aead, err := cipher.NewGCMWithRandomNonce(block)
			check(err)
			box := vm.NewObject()
			box.Set("seal", func(call goja.FunctionCall) goja.Value {
				return vm.ToValue(vm.NewArrayBuffer(aead.Seal(nil, nil, arg(call), nil)))
			})
			box.Set("open", func(call goja.FunctionCall) goja.Value {
				plain, err := aead.Open(nil, nil, arg(call), nil)
				check(err)
				return vm.ToValue(vm.NewArrayBuffer(plain))
			})
			return box
		})
		return pair
	})
}
