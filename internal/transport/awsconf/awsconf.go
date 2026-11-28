// Package awsconf builds lazily constructed AWS clients that share one configuration and one HTTP transport.
package awsconf

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/eventbridge"
	"github.com/aws/aws-sdk-go-v2/service/kms"
)

type Endpoints struct {
	EventBridge string
	KMS         string
}

type Config struct {
	Region      string
	BusName     string
	Endpoints   Endpoints
	Credentials aws.CredentialsProvider
	HTTPClient  aws.HTTPClient
	MaxAttempts int
}

type Clients struct {
	cfg Config

	mu   sync.Mutex
	base *aws.Config
	eb   *eventbridge.Client
	kms  *kms.Client
}

func New(cfg Config) *Clients {
	return &Clients{cfg: cfg}
}

func (c *Clients) Config() Config { return c.cfg }

func (c *Clients) EventBridge(ctx context.Context) (*eventbridge.Client, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.eb != nil {
		return c.eb, nil
	}
	base, err := c.loadLocked(ctx)
	if err != nil {
		return nil, err
	}
	c.eb = eventbridge.NewFromConfig(base, func(o *eventbridge.Options) {
		if c.cfg.Endpoints.EventBridge != "" {
			o.BaseEndpoint = aws.String(c.cfg.Endpoints.EventBridge)
		}
	})
	return c.eb, nil
}

func (c *Clients) KMS(ctx context.Context) (*kms.Client, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.kms != nil {
		return c.kms, nil
	}
	base, err := c.loadLocked(ctx)
	if err != nil {
		return nil, err
	}
	c.kms = kms.NewFromConfig(base, func(o *kms.Options) {
		if c.cfg.Endpoints.KMS != "" {
			o.BaseEndpoint = aws.String(c.cfg.Endpoints.KMS)
		}
	})
	return c.kms, nil
}

func (c *Clients) loadLocked(ctx context.Context) (aws.Config, error) {
	if c.base != nil {
		return *c.base, nil
	}
	var httpClient aws.HTTPClient = newHTTPClient()
	if c.cfg.HTTPClient != nil {
		httpClient = c.cfg.HTTPClient
	}
	opts := []func(*config.LoadOptions) error{config.WithHTTPClient(httpClient)}
	if c.cfg.Region != "" {
		opts = append(opts, config.WithRegion(c.cfg.Region))
	}
	if c.cfg.Credentials != nil {
		opts = append(opts, config.WithCredentialsProvider(c.cfg.Credentials))
	}
	if c.cfg.MaxAttempts > 0 {
		opts = append(opts, config.WithRetryMaxAttempts(c.cfg.MaxAttempts))
	}
	base, err := config.LoadDefaultConfig(ctx, opts...)
	if err != nil {
		return aws.Config{}, Classify("aws config", err)
	}
	if base.Region == "" {
		return aws.Config{}, Classify("aws config", errors.New("no region configured"))
	}
	c.base = &base
	return base, nil
}

func newHTTPClient() *awshttp.BuildableClient {
	return awshttp.NewBuildableClient().WithTransportOptions(func(t *http.Transport) {
		t.MaxIdleConns = 16
		t.MaxIdleConnsPerHost = 4
		t.IdleConnTimeout = 60 * time.Second
	})
}
