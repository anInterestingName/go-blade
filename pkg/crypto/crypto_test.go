package crypto

import (
	"os"
	"reflect"
	"testing"

	"github.com/glebarez/sqlite"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

type sampleSecretAccount struct {
	ID         int64           `gorm:"primaryKey"`
	Phone      EncryptedString `gorm:"column:phone;size:255"`
	PhoneIndex string          `gorm:"column:phone_index;size:64;index"`
}

func TestAESGCM_And_GormEncryptedString(t *testing.T) {
	require.NoError(t, SetGlobalKey("unit-test-master-secret-2026"))

	cipherText, err := Encrypt("13812345678")
	require.NoError(t, err)
	assert.True(t, len(cipherText) > len(CipherPrefix))
	assert.Contains(t, cipherText, CipherPrefix)

	// 幂等防重复加密验证
	cipherAgain, err := Encrypt(cipherText)
	require.NoError(t, err)
	assert.Equal(t, cipherText, cipherAgain)

	plainText, err := Decrypt(cipherText)
	require.NoError(t, err)
	assert.Equal(t, "13812345678", plainText)

	// 验证在 GORM SQLite 中的透明加解密与盲索引精确查找
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	require.NoError(t, db.AutoMigrate(&sampleSecretAccount{}))

	rawPhone := "13988887777"
	acc := sampleSecretAccount{
		ID:         1,
		Phone:      EncryptedString(rawPhone),
		PhoneIndex: BlindIndex(rawPhone),
	}
	require.NoError(t, db.Create(&acc).Error)

	// 1. 直接查询底层原始列值，验证数据库中存储的是 enc:v1: 密文而非明文
	var rawStored string
	require.NoError(t, db.Table("sample_secret_accounts").Select("phone").Where("id = ?", 1).Scan(&rawStored).Error)
	assert.NotEqual(t, rawPhone, rawStored)
	assert.Contains(t, rawStored, CipherPrefix)

	// 2. 通过 BlindIndex 盲索引查询并用 GORM Scan 到 EncryptedString，验证自动解密还原为明文
	var loaded sampleSecretAccount
	require.NoError(t, db.Where("phone_index = ?", BlindIndex(rawPhone)).First(&loaded).Error)
	assert.Equal(t, rawPhone, loaded.Phone.String())
}

type sampleUserMaskVO struct {
	RealName string `mask:"name"`
	Phone    string `mask:"phone"`
	Email    string `mask:"email"`
	IDCard   string `mask:"id_card"`
	BankCard string `mask:"bank_card"`
	Secret   string `mask:"secret"`
}

func TestMaskStruct_AllRules(t *testing.T) {
	list := []*sampleUserMaskVO{
		{
			RealName: "诸葛孔明",
			Phone:    "13812345678",
			Email:    "kongming@blade.io",
			IDCard:   "110101199003078888",
			BankCard: "6222021234567890123",
			Secret:   "my-private-token",
		},
	}

	MaskStruct(&list)

	assert.Equal(t, "诸**明", list[0].RealName)
	assert.Equal(t, "138****5678", list[0].Phone)
	assert.Equal(t, "k***g@blade.io", list[0].Email)
	assert.Equal(t, "110101********8888", list[0].IDCard)
	assert.Equal(t, "6222********0123", list[0].BankCard)
	assert.Equal(t, "******", list[0].Secret)
}

func TestMaskPhone_And_MaskIDCard(t *testing.T) {
	assert.Equal(t, "", MaskPhone(""))
	assert.Equal(t, "138****5678", MaskPhone("13812345678"))
	assert.Equal(t, MaskedPlaceholder, MaskPhone("12"))
	assert.Equal(t, "1****4", MaskPhone("1234"))
	assert.Equal(t, "", MaskIDCard("   "))
	assert.Equal(t, "110101********1234", MaskIDCard("110101199003071234"))
	assert.Equal(t, "1****5", MaskIDCard("12345"))
}

func TestInitDefaultKey_TightenedByEnvironment(t *testing.T) {
	t.Cleanup(func() {
		initDefaultKey(os.Getenv)
	})

	// 1. 未设置 APP_ENV 或生产/测试环境未配置 BLADE_CRYPTO_MASTER_KEY 时拒绝加载硬编码默认密钥（Fail-Closed）
	for _, env := range []string{"", "prod", "PROD", "test"} {
		t.Run("fail_closed_"+env, func(t *testing.T) {
			initDefaultKey(func(key string) string {
				if key == "APP_ENV" {
					return env
				}
				return ""
			})

			assert.False(t, IsInitialized())

			_, err := Encrypt("secret-payload")
			require.ErrorIs(t, err, ErrCipherNotInitialized)

			_, err = Decrypt(CipherPrefix + "AAAA")
			require.ErrorIs(t, err, ErrCipherNotInitialized)

			_, err = EncryptedString("secret-payload").Value()
			require.ErrorIs(t, err, ErrCipherNotInitialized)

			assert.Panics(t, func() {
				_ = BlindIndex("13800138000")
			})
		})
	}

	// 2. 生产环境通过 BLADE_CRYPTO_MASTER_KEY 注入独立主密钥时正常工作，且密文与开发兜底密钥隔离
	initDefaultKey(func(key string) string {
		switch key {
		case "APP_ENV":
			return "prod"
		case EnvMasterKey:
			return "prod-explicit-master-secret-2026"
		default:
			return ""
		}
	})
	prodCipher, err := Encrypt("hello-prod")
	require.NoError(t, err)
	assert.True(t, IsInitialized())
	prodPlain, err := Decrypt(prodCipher)
	require.NoError(t, err)
	assert.Equal(t, "hello-prod", prodPlain)
	prodIdx := BlindIndex("13800138000")
	assert.Len(t, prodIdx, 64)

	// 3. dev 环境下兼容默认密钥，且与显式 prod 密钥产生的盲索引/密文不同
	initDefaultKey(func(key string) string {
		if key == "APP_ENV" {
			return "dev"
		}
		return ""
	})
	_, err = Decrypt(prodCipher)
	require.Error(t, err)
	assert.True(t, IsInitialized())
	assert.NotEqual(t, prodIdx, BlindIndex("13800138000"))
}

type cyclicMaskNode struct {
	Phone string `mask:"phone"`
	Next  *cyclicMaskNode
}

type cyclicPlainNode struct {
	Name string
	Next *cyclicPlainNode
}

type interfaceMaskHolder struct {
	Payload any
}

func TestMaskStruct_CyclicAndInterfacePlans(t *testing.T) {
	assert.True(t, TypeNeedsMask(reflect.TypeOf(cyclicMaskNode{})))
	assert.False(t, TypeNeedsMask(reflect.TypeOf(cyclicPlainNode{})))
	assert.True(t, TypeNeedsMask(reflect.TypeOf(interfaceMaskHolder{})))

	root := &cyclicMaskNode{Phone: "13812345678"}
	child := &cyclicMaskNode{Phone: "13987654321", Next: root}
	root.Next = child
	MaskStruct(root)
	assert.Equal(t, "138****5678", root.Phone)
	assert.Equal(t, "139****4321", child.Phone)

	holder := &interfaceMaskHolder{
		Payload: &cyclicMaskNode{Phone: "13611112222"},
	}
	MaskStruct(holder)
	assert.Equal(t, "136****2222", holder.Payload.(*cyclicMaskNode).Phone)
}

func BenchmarkMaskStruct(b *testing.B) {
	b.Run("plain", func(b *testing.B) {
		node := &cyclicPlainNode{Name: "blade"}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			MaskStruct(node)
		}
	})
	b.Run("masked", func(b *testing.B) {
		type userVO struct {
			Name   string
			Phone  string `mask:"phone"`
			IDCard string `mask:"id_card"`
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			vo := userVO{Name: "alice", Phone: "13812345678", IDCard: "110101199001011234"}
			MaskStruct(&vo)
		}
	})
}
