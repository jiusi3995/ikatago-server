package nat

import (
	"context"
	"errors"
	"fmt"
	syslog "log"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/fatedier/frp/client"
	"github.com/fatedier/frp/models/auth"
	"github.com/fatedier/frp/models/config"
	"github.com/fatedier/frp/utils/log"
	"github.com/fatedier/frp/utils/version"
	"github.com/fatedier/golib/crypto"
	myconfig "github.com/kinfkong/ikatago-server/config"
	"github.com/kinfkong/ikatago-server/event"
	myutils "github.com/kinfkong/ikatago-server/utils"
	"github.com/spf13/cobra"

	_ "github.com/kinfkong/ikatago-server/nat/assets/frpc/statik"
)

const (
	CfgFileTypeIni = iota
	CfgFileTypeCmd
)

var (
	cfgFile     string
	showVersion bool

	serverAddr      string
	user            string
	protocol        string
	token           string
	logLevel        string
	logFile         string
	logMaxDays      int
	disableLogColor bool

	proxyName         string
	localIp           string
	localPort         int
	remotePort        int
	useEncryption     bool
	useCompression    bool
	customDomains     string
	subDomain         string
	httpUser          string
	httpPwd           string
	locations         string
	hostHeaderRewrite string
	role              string
	sk                string
	multiplexer       string
	serverName        string
	bindAddr          string
	bindPort          int

	kcpDoneCh chan struct{}

	frpMu          sync.Mutex
	initFRPOnce    sync.Once
	runningService *client.Service
)

func init() {
	if os.Getenv("KNAT_AUTOGEN_TUNNEL_NAME") == "" {
		tunnelName := myutils.RandStringRunes(16) + "_" + strconv.Itoa(os.Getpid())
		_ = os.Setenv("KNAT_AUTOGEN_TUNNEL_NAME", tunnelName)
	}
}

func HasRealExternalFRPConfig() bool {
	addr := strings.TrimSpace(os.Getenv("KNAT_SERVER_ADDR"))
	return addr != "" && addr != "xx.xx.xx.xx"
}

func InitFRP() {
	initFRPOnce.Do(func() {
		rootCmd.PersistentFlags().StringVarP(&cfgFile, "config", "c", "./frpc.ini", "config file of frpc")
		rootCmd.PersistentFlags().BoolVarP(&showVersion, "version", "v", false, "version of frpc")
		kcpDoneCh = make(chan struct{})
	})
}

var rootCmd = &cobra.Command{
	Use:   "frpc",
	Short: "frpc is the client of frp (https://github.com/fatedier/frp)",
	RunE: func(cmd *cobra.Command, args []string) error {
		if showVersion {
			fmt.Println(version.Full())
			return nil
		}
		err := runClient(cfgFile)
		if err != nil {
			fmt.Printf("failed run frp client: %+v", err)
			os.Exit(1)
		}
		return nil
	},
}

func Execute() {
	if err := rootCmd.Execute(); err != nil {
		os.Exit(1)
	}
}

func handleSignal(svr *client.Service) {
	ch := make(chan os.Signal, 1)
	signal.Notify(ch, syscall.SIGINT, syscall.SIGTERM)
	<-ch
	svr.Close()
	time.Sleep(250 * time.Millisecond)
	close(kcpDoneCh)
}

func parseClientCommonCfg(fileType int, content string) (cfg config.ClientCommonConf, err error) {
	if fileType == CfgFileTypeIni {
		cfg, err = parseClientCommonCfgFromIni(content)
	} else if fileType == CfgFileTypeCmd {
		cfg, err = parseClientCommonCfgFromCmd()
	}
	if err != nil {
		return
	}
	err = cfg.Check()
	return
}

func parseClientCommonCfgFromIni(content string) (config.ClientCommonConf, error) {
	cfg, err := config.UnmarshalClientConfFromIni(content)
	if err != nil {
		return config.ClientCommonConf{}, err
	}
	return cfg, nil
}

func parseClientCommonCfgFromCmd() (cfg config.ClientCommonConf, err error) {
	cfg = config.GetDefaultClientConf()

	host, portStr, splitErr := net.SplitHostPort(serverAddr)
	if splitErr != nil {
		err = fmt.Errorf("invalid server_addr: %w", splitErr)
		return
	}
	if host != "" {
		cfg.ServerAddr = host
	}
	cfg.ServerPort, err = strconv.Atoi(portStr)
	if err != nil {
		err = fmt.Errorf("invalid server_addr port: %w", err)
		return
	}

	cfg.User = user
	cfg.Protocol = protocol
	cfg.LogLevel = logLevel
	cfg.LogFile = logFile
	cfg.LogMaxDays = int64(logMaxDays)
	if logFile == "console" {
		cfg.LogWay = "console"
	} else {
		cfg.LogWay = "file"
	}
	cfg.DisableLogColor = disableLogColor

	cfg.AuthClientConfig = auth.GetDefaultAuthClientConf()
	cfg.Token = token
	return
}

func runClient(cfgFilePath string) (err error) {
	var content string
	content, err = config.GetRenderedConfFromFile(cfgFilePath)
	if err != nil {
		return
	}
	cfg, err := parseClientCommonCfg(CfgFileTypeIni, content)
	if err != nil {
		return
	}
	pxyCfgs, visitorCfgs, err := config.LoadAllConfFromIni(cfg.User, content, cfg.Start)
	if err != nil {
		return err
	}
	err = startService(cfg, pxyCfgs, visitorCfgs, cfgFilePath)
	return
}

func startService(cfg config.ClientCommonConf, pxyCfgs map[string]config.ProxyConf, visitorCfgs map[string]config.VisitorConf, cfgFile string) (err error) {
	log.InitLog(cfg.LogWay, cfg.LogFile, cfg.LogLevel, cfg.LogMaxDays, cfg.DisableLogColor)

	if cfg.DnsServer != "" {
		s := cfg.DnsServer
		if !strings.Contains(s, ":") {
			s += ":53"
		}
		net.DefaultResolver = &net.Resolver{
			PreferGo: true,
			Dial: func(ctx context.Context, network, address string) (net.Conn, error) {
				return net.Dial("udp", s)
			},
		}
	}
	svr, errRet := client.NewService(cfg, pxyCfgs, visitorCfgs, cfgFile)
	if errRet != nil {
		return errRet
	}
	frpMu.Lock()
	runningService = svr
	frpMu.Unlock()

	if cfg.Protocol == "kcp" {
		go handleSignal(svr)
	}

	err = svr.Run()
	if cfg.Protocol == "kcp" {
		<-kcpDoneCh
	}
	return err
}

type FRP struct {
	Host       string `json:"host"`
	Port       int    `json:"port"`
	configFile string
	runErrCh   chan error
	stopCh     chan struct{}
	stopOnce   sync.Once
}

func (frp *FRP) InitWithConfig(configObject map[string]interface{}) error {
	if os.Getenv("KNAT_SERVER_ADDR") == "" {
		_ = os.Setenv("KNAT_SERVER_ADDR", "xx.xx.xx.xx")
	}
	if os.Getenv("KNAT_SERVER_PORT") == "" {
		_ = os.Setenv("KNAT_SERVER_PORT", "xxxx")
	}
	if os.Getenv("KNAT_SERVER_TOKEN") == "" {
		_ = os.Setenv("KNAT_SERVER_TOKEN", "xxxx")
	}

	frpConfigFileV, ok := configObject["config_file"]
	if !ok {
		syslog.Printf("ERROR missing config_file\n")
		return errors.New("missing_config_file")
	}
	frpConfigFile, ok := frpConfigFileV.(string)
	if !ok || strings.TrimSpace(frpConfigFile) == "" {
		syslog.Printf("ERROR invalid config_file type\n")
		return errors.New("invalid_config_file")
	}
	if !myutils.FileExists(frpConfigFile) {
		syslog.Printf("ERROR frp config file not found: %s\n", frpConfigFile)
		return errors.New("file_not_found")
	}
	frp.configFile = frpConfigFile
	frp.runErrCh = make(chan error, 1)
	frp.stopCh = make(chan struct{})

	crypto.DefaultSalt = "frp"
	InitFRP()
	return nil
}

func (frp *FRP) Close() error {
	frp.stopOnce.Do(func() {
		if frp.stopCh != nil {
			close(frp.stopCh)
		}
		frpMu.Lock()
		svr := runningService
		runningService = nil
		frpMu.Unlock()
		if svr != nil {
			svr.Close()
		}
	})
	return nil
}

func (frp *FRP) RunAsync() error {
	go func() {
		if err := runClient(frp.configFile); err != nil {
			syslog.Printf("ERROR frpc exited with error: %+v\n", err)
			select {
			case frp.runErrCh <- err:
			default:
			}
		}
	}()

	if err := frp.waitUntilReady(60); err != nil {
		return err
	}
	frp.checkProxyStatusAsync()
	return nil
}

func (frp *FRP) checkProxyStatusAsync() {
	go func() {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-frp.stopCh:
				return
			case <-ticker.C:
				_ = frp.waitUntilReady(60)
			}
		}
	}()
}

func (frp *FRP) waitUntilReady(timeout int) error {
	ready := false
	warnedMismatch := false
	endTime := time.Now().Add(time.Duration(timeout) * time.Second)
	for {
		if time.Now().After(endTime) {
			break
		}
		select {
		case <-frp.stopCh:
			return errors.New("frp_closed")
		case err := <-frp.runErrCh:
			return fmt.Errorf("frpc failed: %w", err)
		default:
		}

		frpMu.Lock()
		svr := runningService
		frpMu.Unlock()

		if svr != nil {
			ctl := svr.GetController()
			if ctl == nil {
				time.Sleep(100 * time.Millisecond)
				continue
			}
			pm := ctl.GetProxyManager()
			if pm == nil {
				time.Sleep(100 * time.Millisecond)
				continue
			}
			serverListenPort, _ := myconfig.GetServerListenPort()
			pss := pm.GetAllProxyStatus()
			for _, ps := range pss {
				if ps == nil || ps.Cfg == nil {
					continue
				}
				basicInfo := ps.Cfg.GetBaseInfo()
				if basicInfo == nil {
					continue
				}
				if basicInfo.LocalPort != serverListenPort {
					if !warnedMismatch && ps.Status == "running" {
						syslog.Printf("WARN frpc proxy [%s] local_port=%d does not match server.listen port=%d", ps.Name, basicInfo.LocalPort, serverListenPort)
						warnedMismatch = true
					}
					continue
				}
				if ps.Status == "running" {
					host, portStr, splitErr := net.SplitHostPort(ps.RemoteAddr)
					if splitErr != nil {
						continue
					}
					port, convErr := strconv.Atoi(strings.TrimSpace(portStr))
					if convErr != nil || port < 1 || port > 65535 {
						continue
					}
					host = strings.TrimSpace(host)
					if len(host) == 0 {
						host = svr.GetClientCommonConf().ServerAddr
					}
					if override := os.Getenv("OVERRIDE_KNAT_SERVER_ADDR"); override != "" {
						host = override
					}

					frpMu.Lock()
					changed := false
					if frp.Port != port || frp.Host != host {
						if frp.Host != "" {
							changed = true
						}
						frp.Port = port
						frp.Host = host
					}
					frpMu.Unlock()

					if changed {
						syslog.Printf("port changed to: %s:%d", host, port)
						event.GetService().Publish(event.EventFRPPortChanged, host, port)
					}
					ready = true
				}
			}
		}
		if ready {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if ready {
		return nil
	}
	syslog.Printf("ERROR cannot connect to the frp server\n")
	return errors.New("timeout")
}

func (frp *FRP) GetInfo() (Info, error) {
	frpMu.Lock()
	defer frpMu.Unlock()
	return Info{
		Host: frp.Host,
		Port: frp.Port,
	}, nil
}
