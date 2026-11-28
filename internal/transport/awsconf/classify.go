package awsconf

import (
	"context"
	"errors"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/smithy-go"

	"github.com/comms-broker/gm-runner/internal/transport"
)

var retryableCodes = map[string]struct{}{
	"InternalError":              {},
	"InternalFailure":            {},
	"InternalException":          {},
	"InternalServerError":        {},
	"ServiceUnavailable":         {},
	"KmsThrottled":               {},
	"ThrottlingException":        {},
	"KMSInternalException":       {},
	"DependencyTimeoutException": {},
	"KeyUnavailableException":    {},
}

var sdkRetryables = retry.IsErrorRetryables(retry.DefaultRetryables)

func Classify(op string, err error) error {
	if err == nil {
		return nil
	}
	if IsRetryableCode(errorCode(err)) {
		return transport.Retryable(op, err)
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return transport.Retryable(op, err)
	}
	if sdkRetryables.IsErrorRetryable(err) == aws.TrueTernary {
		return transport.Retryable(op, err)
	}
	var re *awshttp.ResponseError
	if errors.As(err, &re) && (re.HTTPStatusCode() >= 500 || re.HTTPStatusCode() == 429) {
		return transport.Retryable(op, err)
	}
	return transport.Permanent(op, err)
}

func IsRetryableCode(code string) bool {
	if code == "" {
		return false
	}
	if _, ok := retryableCodes[code]; ok {
		return true
	}
	return retry.RetryableErrorCode{Codes: retry.DefaultThrottleErrorCodes}.IsErrorRetryable(&smithy.GenericAPIError{Code: code}) == aws.TrueTernary ||
		retry.RetryableErrorCode{Codes: retry.DefaultRetryableErrorCodes}.IsErrorRetryable(&smithy.GenericAPIError{Code: code}) == aws.TrueTernary
}

func errorCode(err error) string {
	var api smithy.APIError
	if errors.As(err, &api) {
		return api.ErrorCode()
	}
	return ""
}
