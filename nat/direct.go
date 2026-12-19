package nat

import (
	"errors"
	"log"

	"github.com/kinfkong/ikatago-server/utils"
)

type Direct struct {
	Host string `json:"host"`
	Port int    `json:"port"`
}

var _ Provider = (&Direct{})

func (direct *Direct) InitWithConfig(configObject map[string]interface{}) error {
	hostV, ok := configObject["host"]
	if !ok {
		log.Printf("ERROR missing host config for the direct nat.")
		return errors.New("missing_host")
	}
	host, ok := hostV.(string)
	if !ok || host == "" {
		log.Printf("ERROR host configure should be a non-empty string")
		return errors.New("invalid_host")
	}
	portV, ok := configObject["port"]
	if !ok {
		log.Printf("ERROR missing port config for the direct nat.")
		return errors.New("missing_port")
	}
	port, err := utils.GetJSONIntNumber(portV)
	if err != nil || port < 1 || port > 65535 {
		log.Printf("ERROR cannot convert port to a valid port number: %v", portV)
		return errors.New("invalid_port")
	}
	direct.Host = host
	direct.Port = port
	return nil
}

func (direct *Direct) RunAsync() error {
	return nil
}

func (direct *Direct) GetInfo() (Info, error) {
	return Info{
		Host: direct.Host,
		Port: direct.Port,
	}, nil
}
