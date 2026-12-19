package storage

import (
	"encoding/json"
	"errors"
	"io"
	"log"
	"strings"
	"time"

	aliynOss "github.com/aliyun/aliyun-oss-go-sdk/oss"
	"github.com/kinfkong/ikatago-server/model"
	"github.com/kinfkong/ikatago-server/utils"
)

type Oss struct {
	BucketEndpoint  string `json:"bucketEndpoint"`
	BucketName      string `json:"bucketName"`
	AccessKeyId     string `json:"accessKeyId"`
	AccessKeySecret string `json:"accessKeySecret"`

	client *aliynOss.Client
}

func (oss *Oss) Init() error {
	httpClient := utils.NewHTTPClient(30 * time.Second)
	client, err := aliynOss.New(
		"https://"+oss.BucketEndpoint,
		oss.AccessKeyId,
		oss.AccessKeySecret,
		aliynOss.HTTPClient(httpClient),
	)
	if err != nil {
		return err
	}
	oss.client = client
	return nil
}

func (oss *Oss) SaveUserSSHInfo(userSSHInfo model.SSHLoginInfo) error {
	if oss.client == nil {
		return errors.New("oss_client_not_initialized")
	}
	fileKey := "users/" + userSSHInfo.User + ".ssh.json"
	bucket, err := oss.client.Bucket(oss.BucketName)
	if err != nil {
		return err
	}
	readReader, err := bucket.GetObject(fileKey)
	found := false
	if err != nil {
		if !strings.Contains(err.Error(), "ErrorCode=NoSuchKey") {
			log.Printf("ERROR failed to save user to oss: %s, %+v", userSSHInfo.User, err)
			return err
		}
	} else {
		found = true
	}
	if readReader != nil {
		defer readReader.Close()
	}
	if found {
		existingBytes, err := io.ReadAll(io.LimitReader(readReader, 1024*1024))
		if err != nil {
			return err
		}
		existingData := model.SSHLoginInfo{}
		if err := json.Unmarshal(existingBytes, &existingData); err != nil {
			log.Printf("WARN existing remote ssh.json for user [%s] is malformed, overwriting: %v", userSSHInfo.User, err)
		} else if existingData.Protected {
			log.Printf("")
			log.Printf("==== WARNING ====")
			log.Printf("WARN: user [%s] is PROTECTED in other platform!!! You cannot use this username, please change to another username.", userSSHInfo.User)
			log.Printf("==== WARNING ====")
			return nil
		}
	}
	userSSHInfo.Protected = false
	jsonV, err := json.Marshal(userSSHInfo)
	if err != nil {
		return err
	}

	reader := strings.NewReader(string(jsonV))
	if err := bucket.PutObject(fileKey, reader, aliynOss.ACL(aliynOss.ACLPublicRead)); err != nil {
		return err
	}
	return nil
}
