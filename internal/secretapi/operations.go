package secretapi

import (
	"context"

	"github.com/yavosh/pail/internal/secret"
)

type tag struct {
	Key   string
	Value string
}

type createRequest struct {
	Name                        string
	Description                 string
	KMSKeyID                    string `json:"KmsKeyId"`
	ClientRequestToken          *string
	SecretString                *string
	SecretBinary                []byte
	Tags                        []tag
	AddReplicaRegions           []struct{}
	ForceOverwriteReplicaSecret bool
	Type                        string
}

type createResponse struct {
	ARN       string
	Name      string
	VersionID string `json:"VersionId,omitempty"`
}

func (h *handler) createSecret(ctx context.Context, in createRequest) (createResponse, error) {
	if len(in.AddReplicaRegions) > 0 || in.ForceOverwriteReplicaSecret || in.Type != "" {
		return createResponse{}, &secret.Error{Code: "InvalidParameterException", Message: "replica regions and external secrets are not supported"}
	}
	tags := make([]secret.Tag, 0, len(in.Tags))
	for _, t := range in.Tags {
		tags = append(tags, secret.Tag{Key: t.Key, Value: t.Value})
	}
	result, err := h.secrets.Create(ctx, secret.CreateInput{
		Name: in.Name, Description: in.Description, KMSKeyID: in.KMSKeyID,
		ClientRequestToken: in.ClientRequestToken, SecretString: in.SecretString, SecretBinary: in.SecretBinary,
		Tags: tags,
	})
	return createResponse{ARN: result.ARN, Name: result.Name, VersionID: result.VersionID}, err
}

type describeRequest struct {
	SecretID string `json:"SecretId"`
}

type describeResponse struct {
	ARN                string
	Name               string
	Description        string `json:",omitempty"`
	KMSKeyID           string `json:"KmsKeyId,omitempty"`
	CreatedDate        float64
	LastChangedDate    float64
	Tags               []tag               `json:",omitempty"`
	VersionIDsToStages map[string][]string `json:"VersionIdsToStages,omitempty"`
}

func (h *handler) describeSecret(ctx context.Context, in describeRequest) (describeResponse, error) {
	result, err := h.secrets.Describe(ctx, in.SecretID)
	if err != nil {
		return describeResponse{}, err
	}
	tags := make([]tag, 0, len(result.Tags))
	for _, t := range result.Tags {
		tags = append(tags, tag{Key: t.Key, Value: t.Value})
	}
	return describeResponse{
		ARN: result.ARN, Name: result.Name, Description: result.Description, KMSKeyID: result.KMSKeyID,
		CreatedDate: result.CreatedDate, LastChangedDate: result.LastChangedDate,
		Tags: tags, VersionIDsToStages: result.VersionIDsToStages,
	}, nil
}

type getRequest struct {
	SecretID     string  `json:"SecretId"`
	VersionID    *string `json:"VersionId"`
	VersionStage *string
}

type getResponse struct {
	ARN           string
	Name          string
	VersionID     string `json:"VersionId"`
	VersionStages []string
	CreatedDate   float64
	SecretString  *string `json:",omitempty"`
	SecretBinary  []byte  `json:",omitempty"`
}

func (h *handler) getSecretValue(ctx context.Context, in getRequest) (getResponse, error) {
	result, err := h.secrets.Get(ctx, secret.GetInput{
		SecretID: in.SecretID, VersionID: in.VersionID, VersionStage: in.VersionStage,
	})
	return getResponse{
		ARN: result.ARN, Name: result.Name, VersionID: result.VersionID, VersionStages: result.VersionStages,
		CreatedDate: result.CreatedDate, SecretString: result.SecretString, SecretBinary: result.SecretBinary,
	}, err
}

type putRequest struct {
	SecretID           string `json:"SecretId"`
	ClientRequestToken *string
	SecretString       *string
	SecretBinary       []byte
	VersionStages      []string
	RotationToken      string
}

type putResponse struct {
	ARN           string
	Name          string
	VersionID     string `json:"VersionId"`
	VersionStages []string
}

func (h *handler) putSecretValue(ctx context.Context, in putRequest) (putResponse, error) {
	if in.RotationToken != "" {
		return putResponse{}, &secret.Error{Code: "InvalidParameterException", Message: "rotation tokens are not supported"}
	}
	result, err := h.secrets.Put(ctx, secret.PutInput{
		SecretID: in.SecretID, ClientRequestToken: in.ClientRequestToken,
		SecretString: in.SecretString, SecretBinary: in.SecretBinary, VersionStages: in.VersionStages,
	})
	return putResponse{
		ARN: result.ARN, Name: result.Name, VersionID: result.VersionID, VersionStages: result.VersionStages,
	}, err
}
