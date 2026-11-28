// Package kms implements transport.Decrypter on KMS Decrypt.
package kms

import (
	"bytes"
	"context"
	"errors"

	"github.com/aws/aws-sdk-go-v2/aws"
	awskms "github.com/aws/aws-sdk-go-v2/service/kms"

	"github.com/comms-broker/gm-runner/internal/transport"
	"github.com/comms-broker/gm-runner/internal/transport/awsconf"
)

const op = "kms decrypt"

type Client struct {
	clients *awsconf.Clients
}

var _ transport.Decrypter = (*Client)(nil)

func New(clients *awsconf.Clients) *Client {
	return &Client{clients: clients}
}

func (c *Client) Decrypt(ctx context.Context, keyID string, ciphertext []byte, encryptionContext map[string]string) ([]byte, error) {
	if err := transport.ValidateDecrypt(keyID, ciphertext, encryptionContext); err != nil {
		return nil, err
	}
	client, err := c.clients.KMS(ctx)
	if err != nil {
		return nil, err
	}
	out, err := client.Decrypt(ctx, &awskms.DecryptInput{
		KeyId:             aws.String(keyID),
		CiphertextBlob:    ciphertext,
		EncryptionContext: encryptionContext,
	})
	if err != nil {
		return nil, awsconf.Classify(op, err)
	}
	if len(out.Plaintext) == 0 {
		return nil, transport.Retryable(op, errors.New("response carries no plaintext"))
	}
	return bytes.Clone(out.Plaintext), nil
}
