package awsinput

import (
	"context"
	"errors"
	"os"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/secretsmanager"
)

const SecretScheme = "secretsmanager://"

func ReadFile(ctx context.Context, path string) ([]byte, error) {
	name, ok := strings.CutPrefix(path, SecretScheme)
	if !ok {
		return os.ReadFile(path)
	}
	if name == "" {
		return nil, errors.New("missing Secrets Manager secret name")
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	cfg, err := awsconfig.LoadDefaultConfig(ctx, awsconfig.WithDefaultRegion("ap-northeast-2"))
	if err != nil {
		return nil, err
	}
	out, err := secretsmanager.NewFromConfig(cfg).GetSecretValue(ctx,
		&secretsmanager.GetSecretValueInput{SecretId: aws.String(name)})
	if err != nil {
		return nil, err
	}
	if out.SecretString == nil {
		return nil, errors.New("expected a Secrets Manager SecretString")
	}
	return []byte(*out.SecretString), nil
}
