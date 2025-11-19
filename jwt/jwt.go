package jwt

import (
	"blog-admin/pkg/response/xerr"
	"time"

	"github.com/golang-jwt/jwt/v4"
	"github.com/zeromicro/go-zero/core/logx"
)

type CustomClaims struct {
	Uid  uint64   `json:"uid"`
	Role []uint64 `json:"role"`
	Uuid string   `json:"uuid"`
	jwt.RegisteredClaims
}

func GenerateToken(uid uint64, role []uint64, uuid string, secretKey string, accessExpire int64) (token string, err error) {
	token, err = getJwtToken(secretKey, accessExpire, uid, role, uuid)
	if err != nil {
		return "", xerr.NewErrCode(xerr.ErrorTokenGenerate)
	}
	return
}

func getJwtToken(secretKey string, seconds int64, userId uint64, role []uint64, uuid string) (string, error) {
	now := time.Now()
	claims := CustomClaims{
		Uid:  userId,
		Role: role,
		Uuid: uuid,
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer:    "sys",
			IssuedAt:  jwt.NewNumericDate(now),
			ExpiresAt: jwt.NewNumericDate(now.Add(time.Duration(seconds) * time.Second)),
		},
	}

	token := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
	jwt, err := token.SignedString([]byte(secretKey))
	return jwt, err
}

func ParseToken(tokenString, secretKey string) (*CustomClaims, error) {
	token, err := jwt.ParseWithClaims(tokenString, &CustomClaims{}, func(token *jwt.Token) (interface{}, error) {
		return []byte(secretKey), nil
	})
	if err != nil {
		logx.Error("ParseToken: ", err)
		return nil, xerr.NewErrCode(xerr.ErrorTokenInvalid)
	}

	if !token.Valid {
		return nil, xerr.NewErrCode(xerr.ErrorTokenExpire)
	}

	claims, ok := token.Claims.(*CustomClaims)
	if !ok {
		return nil, xerr.NewErrCode(xerr.ErrorTokenInvalid)
	}

	return claims, nil
}
