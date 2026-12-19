package config

import (
	"errors"
	"log"
	"net"
	"strconv"
	"strings"
	"sync"

	"github.com/kinfkong/ikatago-server/utils"
	"github.com/spf13/viper"
)

var (
	configMu sync.RWMutex
	config   *viper.Viper
)

func Init(configFile *string) {
	v := viper.New()
	if configFile != nil {
		v.SetConfigFile(*configFile)
	}
	v.SetDefault("world.url", utils.WorldURL)
	if configFile != nil {
		err := v.ReadInConfig()
		if err != nil {
			log.Fatal("error on parsing configuration file", err)
		}
	}
	SetConfig(v)
}

func SetConfig(v *viper.Viper) {
	configMu.Lock()
	config = v
	configMu.Unlock()
}

func GetConfig() *viper.Viper {
	configMu.RLock()
	v := config
	configMu.RUnlock()
	return v
}

func GetServerListenAddr() string {
	v := GetConfig()
	if v == nil {
		return "0.0.0.0:2223"
	}
	addr := strings.TrimSpace(v.GetString("server.listen"))
	if addr == "" {
		return "0.0.0.0:2223"
	}
	return addr
}

func GetServerListenPort() (int, error) {
	serverAddr := GetServerListenAddr()
	_, portStr, err := net.SplitHostPort(serverAddr)
	if err != nil {
		return 0, errors.New("invalid_server_addr")
	}
	port, err := strconv.Atoi(strings.TrimSpace(portStr))
	if err != nil || port < 1 || port > 65535 {
		return 0, errors.New("invalid_server_addr")
	}
	return port, nil
}

func GetUseGPUs() string {
	v := GetConfig()
	if v == nil {
		return ""
	}
	if top := strings.TrimSpace(v.GetString("useGPUs")); top != "" {
		return top
	}
	return strings.TrimSpace(v.GetString("server.useGPUs"))
}
