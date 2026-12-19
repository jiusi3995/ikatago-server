package nat

import (
	"errors"
	"log"
	"net"
	"sync"

	"github.com/kinfkong/ikatago-server/config"
)

var gProvider Provider
var gProviderMutex sync.Mutex

func ResetNatProviderForTest() {
	gProviderMutex.Lock()
	gProvider = nil
	gProviderMutex.Unlock()
}

func InitDirectFallback() (Provider, error) {
	gProviderMutex.Lock()
	defer gProviderMutex.Unlock()

	if gProvider != nil {
		return gProvider, nil
	}
	if config.GetConfig() != nil {
		if directCfg := config.GetConfig().GetStringMap("nats.direct"); len(directCfg) > 0 {
			d := &Direct{}
			if err := d.InitWithConfig(directCfg); err == nil {
				gProvider = d
				return d, nil
			}
		}
	}
	port, err := config.GetServerListenPort()
	if err != nil {
		return nil, err
	}
	host := "127.0.0.1"
	if h, _, splitErr := net.SplitHostPort(config.GetServerListenAddr()); splitErr == nil && h != "" && h != "0.0.0.0" && h != "::" {
		host = h
	}
	d := &Direct{Host: host, Port: port}
	gProvider = d
	return d, nil
}

func GetNatProvider() (Provider, error) {
	gProviderMutex.Lock()
	defer gProviderMutex.Unlock()

	if gProvider != nil {
		return gProvider, nil
	}
	natName := config.GetConfig().GetString("use_nat")
	if len(natName) == 0 {
		log.Printf("ERROR nat name is not specified.")
		return nil, errors.New("invalid_use_nat")
	}
	natConfig := config.GetConfig().GetStringMap("nats." + natName)
	if len(natConfig) == 0 {
		log.Printf("ERROR cannot find config of: nats.%s", natName)
		return nil, errors.New("nat_name_not_found")
	}
	natType, ok := natConfig["type"]
	if !ok {
		log.Printf("ERROR cannot find type in the nat config")
		return nil, errors.New("missing_type")
	}
	var provider Provider
	if natType == "frp" {
		provider = &FRP{}
	} else if natType == "direct" {
		provider = &Direct{}
	} else {
		log.Printf("ERROR nat type is not supported: %v\n", natType)
		return nil, errors.New("nat_not_supported")
	}

	if err := provider.InitWithConfig(natConfig); err != nil {
		log.Printf("ERROR cannot init nat")
		return nil, err
	}
	gProvider = provider
	return provider, nil
}
