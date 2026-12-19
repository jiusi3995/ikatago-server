package katago

import (
	"fmt"
	"strconv"

	"github.com/kinfkong/ikatago-server/config"
	"github.com/kinfkong/ikatago-server/utils"
)

func ChangePowerLimit() error {
	if config.GetConfig() == nil {
		return nil
	}
	enabled := config.GetConfig().GetBool("systemManager.enable")
	if !enabled {
		return nil
	}
	api := config.GetConfig().GetString("systemManager.api")
	if len(api) == 0 {
		return nil
	}
	powerLimit := config.GetConfig().GetInt("systemManager.powerLimit")
	if powerLimit <= 0 {
		return nil
	}
	var url string
	useGPUs := config.GetUseGPUs()
	if len(useGPUs) == 0 {
		url = api + "/powerLimitAllGPUs?pl=" + strconv.Itoa(powerLimit)
	} else {
		url = api + "/powerLimit?pl=" + strconv.Itoa(powerLimit) + "&gpus=" + useGPUs
	}
	response, err := utils.DoHTTPRequestWithTimeout("GET", url, nil, nil, float64(30))
	if err != nil {
		fmt.Printf("failed to do http request to url: %v, err: %v", url, err)
		return err
	}
	fmt.Println(response)
	return nil
}
