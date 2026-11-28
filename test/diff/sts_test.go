package diff

import (
	"encoding/xml"
	"errors"
	"fmt"
	"net/http"
	"strings"
)

type stsIdentityResponse struct {
	XMLName xml.Name `xml:"https://sts.amazonaws.com/doc/2011-06-15/ GetCallerIdentityResponse"`
	Result  struct {
		ARN     string `xml:"Arn"`
		UserID  string `xml:"UserId"`
		Account string
	} `xml:"GetCallerIdentityResult"`
	RequestID string `xml:"ResponseMetadata>RequestId"`
}

func stsCallerIdentityScenario() scenario {
	return scenario{name: "sts-caller-identity", check: checkSTSCallerIdentity, steps: []step{
		{name: "get-caller-identity", service: "sts", method: http.MethodPost, body: "Action=GetCallerIdentity&Version=2011-06-15"},
	}}
}

func checkSTSCallerIdentity(_ []step, responses []response) error {
	r := responses[0]
	if r.status != http.StatusOK {
		return fmt.Errorf("caller identity status = %d, want 200", r.status)
	}
	var out stsIdentityResponse
	if xml.Unmarshal(r.body, &out) != nil {
		return errors.New("invalid caller identity response")
	}
	arn := strings.SplitN(out.Result.ARN, ":", 6)
	account := out.Result.Account
	if len(account) != 12 || !accountPattern.MatchString(account) || len(arn) != 6 || arn[0] != "arn" || arn[1] != "aws" ||
		(arn[2] != "iam" && arn[2] != "sts") || arn[3] != "" || arn[4] != account || arn[5] == "" || out.Result.UserID == "" {
		return errors.New("caller identity fields do not identify one account")
	}
	if out.RequestID == "" || out.RequestID != r.header.Get("x-amzn-RequestId") {
		return errors.New("caller identity request id does not match the response header")
	}
	return nil
}

// maskSTSIdentity keeps the response shape without retaining the recording identity.
func maskSTSIdentity(body []byte) string {
	var out stsIdentityResponse
	if xml.Unmarshal(body, &out) != nil {
		return "invalid caller identity response"
	}
	out.Result.ARN = "{callerArn}"
	out.Result.UserID = "{callerId}"
	out.Result.Account = "{account}"
	masked, _ := xml.Marshal(out)
	return string(masked)
}
