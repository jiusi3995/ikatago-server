package main

import (
	"bufio"
	b64 "encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/dgrijalva/jwt-go"
	"github.com/jessevdk/go-flags"
	"github.com/kinfkong/ikatago-server/config"
	"github.com/kinfkong/ikatago-server/daemon"
	"github.com/kinfkong/ikatago-server/event"
	"github.com/kinfkong/ikatago-server/katago"
	"github.com/kinfkong/ikatago-server/model"
	"github.com/kinfkong/ikatago-server/nat"
	"github.com/kinfkong/ikatago-server/platform"
	"github.com/kinfkong/ikatago-server/precache"
	"github.com/kinfkong/ikatago-server/preload"
	"github.com/kinfkong/ikatago-server/sshd"
	"github.com/kinfkong/ikatago-server/storage"
	"github.com/kinfkong/ikatago-server/utils"
	"golang.org/x/term"
)

var opts struct {
	World         *string `short:"w" long:"world" description:"The world url."`
	Platform      string  `short:"p" long:"platform" description:"The platform, like aistudio, colab, all"`
	PlatformToken string  `short:"t" long:"token" description:"The token of the platform, like aistudio, colab, all"`
	Direct        bool    `long:"direct" description:"Run in standalone mode (direct TCP or self-hosted KNAT_SERVER_* FRP, skips world.json and OSS)"`
	HashPassword  bool    `long:"hash-password" description:"Read a password from stdin and print its bcrypt hash for userlist.txt, then exit"`
	DaemonPort    *int    `long:"daemon-port" description:"The daemon port if started by daemon"`
	ConfigFile    *string `short:"c" long:"config" description:"The config file of the server (not katago config file)" default:"./config/conf.yaml"`
}

func runHashPasswordCLI() int {
	fd := int(os.Stdin.Fd())
	var rawPassword string
	if term.IsTerminal(fd) {
		fmt.Fprint(os.Stderr, "Enter password: ")
		pwBytes, err := term.ReadPassword(fd)
		fmt.Fprintln(os.Stderr)
		if err != nil {
			fmt.Fprintf(os.Stderr, "ERROR failed to read password: %v\n", err)
			return 1
		}
		rawPassword = string(pwBytes)
	} else {
		reader := bufio.NewReader(os.Stdin)
		line, err := reader.ReadString('\n')
		if err != nil && !errors.Is(err, io.EOF) {
			fmt.Fprintf(os.Stderr, "ERROR failed to read password from stdin: %v\n", err)
			return 1
		}
		rawPassword = strings.TrimRight(line, "\r\n")
	}

	hashed, err := sshd.HashPasswordBcrypt(rawPassword)
	if err != nil {
		fmt.Fprintf(os.Stderr, "ERROR %v\n", err)
		return 1
	}
	fmt.Println(hashed)
	return 0
}

func validatePlatform(p *platform.Platform) error {
	if p == nil {
		return errors.New("invalid_platform")
	}
	pwd, err := os.Getwd()
	if err != nil {
		log.Printf("failed to get wd: %+v", err)
	}
	if p.Name == "aistudio-8v" {
		return errors.New("invalid_token")
	}
	if p.Name == "colab" && !strings.HasPrefix(pwd, "/content") {
		log.Printf("WARN running platform [colab] outside /content (pwd=%s)", pwd)
	}
	return nil
}

func getPlatformFromWorld() (*platform.Platform, error) {
	type World struct {
		Platforms []platform.Platform `json:"platforms"`
		PublicKey string              `json:"publicKey"`
		HomePage  string              `json:"homepage"`
	}
	worldJSONString, err := utils.DoHTTPRequest("GET", config.GetConfig().GetString("world.url"), nil, nil)
	if err != nil {
		return nil, err
	}
	world := &World{}
	if err := json.Unmarshal([]byte(worldJSONString), world); err != nil {
		return nil, err
	}
	targetPlatform := config.GetConfig().GetString("platform.name")
	for i := range world.Platforms {
		p := world.Platforms[i]
		if p.Name == targetPlatform {
			claims, err := validateToken(config.GetConfig().GetString("platform.token"), world.PublicKey)
			if err != nil {
				return nil, err
			}
			dataEncryptKeyPrefixV, ok := claims["dataEncryptKeyPrefix"]
			if !ok {
				return nil, errors.New("cannot find dataEncryptKeyPrefix")
			}
			dataEncryptKeyPrefix, ok := dataEncryptKeyPrefixV.(string)
			if !ok {
				return nil, errors.New("cannot find valid dataEncryptKeyPrefix")
			}
			if err := p.Decrypt(dataEncryptKeyPrefix); err != nil {
				return nil, err
			}
			if err := validatePlatform(&p); err != nil {
				return nil, err
			}
			return &p, nil
		}
	}
	log.Printf("ERROR platform not found in the world. platform: %s", targetPlatform)
	return nil, errors.New("platform_not_found")
}

func validateToken(tokenString string, publicKey string) (jwt.MapClaims, error) {
	claims := jwt.MapClaims{}
	token, err := jwt.ParseWithClaims(tokenString, &claims, func(token *jwt.Token) (interface{}, error) {
		if _, ok := token.Method.(*jwt.SigningMethodRSA); !ok {
			return nil, fmt.Errorf("unexpected signing method: %v", token.Header["alg"])
		}
		pem, err := b64.StdEncoding.DecodeString(publicKey)
		if err != nil {
			return nil, err
		}
		return jwt.ParseRSAPublicKeyFromPEM(pem)
	})
	if err != nil {
		return nil, err
	}
	if !token.Valid {
		return nil, errors.New("invalid_token")
	}
	if aud, _ := claims["aud"]; aud != config.GetConfig().GetString("platform.name") {
		return nil, errors.New("invalid_token")
	}
	var expV int64
	switch exp := claims["exp"].(type) {
	case float64:
		expV = int64(exp)
	case json.Number:
		expV, _ = exp.Int64()
	}
	if expV > 0 {
		expireDate := time.Unix(expV, 0)
		log.Printf("Token will expire at: %v\n", expireDate)
		go func() {
			ticker := time.NewTicker(5 * time.Second)
			defer ticker.Stop()
			for range ticker.C {
				if time.Now().After(expireDate) {
					log.Printf("ERROR Token expired, shutting down...")
					preload.GetService().Shutdown()
					utils.GetCmdManager().KillAllRunningCommandsAndWait(3 * time.Second)
					os.Exit(1)
				}
			}
		}()
	} else {
		log.Printf("WARN token has no exp claim")
	}
	return claims, nil
}

func isStandaloneMode() bool {
	if opts.Direct {
		return true
	}
	if strings.TrimSpace(opts.PlatformToken) != "" {
		return false
	}
	useNat := strings.ToLower(strings.TrimSpace(config.GetConfig().GetString("use_nat")))
	return useNat == "direct" || nat.HasRealExternalFRPConfig()
}

func initConfigFromOpts() {
	config.Init(opts.ConfigFile)

	utils.SetIgnoreEnvProxy(config.GetConfig().GetBool("nat.ignoreEnvProxy"))

	if opts.World != nil {
		config.GetConfig().Set("world.url", *opts.World)
	}
	config.GetConfig().Set("platform.name", opts.Platform)
	config.GetConfig().Set("platform.token", opts.PlatformToken)
	if opts.DaemonPort == nil {
		if portStr := os.Getenv("IKATAGO_DAEMON_PORT"); portStr != "" {
			if port, err := utils.GetJSONIntNumber(portStr); err == nil {
				opts.DaemonPort = &port
			}
		}
	}
	config.GetConfig().Set("daemon.port", opts.DaemonPort)

	if os.Getenv("IKATAGO_AUTH_PUBKEY") != "" {
		config.GetConfig().Set("auth.publicKey", os.Getenv("IKATAGO_AUTH_PUBKEY"))
	}
	if os.Getenv("IKATAGO_CLUSTER_MODE") == "1" {
		config.GetConfig().Set("clusterModeEnabled", true)
	}
}

func main() {
	_, err := flags.Parse(&opts)
	if err != nil {
		var fe *flags.Error
		if errors.As(err, &fe) && fe.Type == flags.ErrHelp {
			os.Exit(0)
		}
		os.Exit(1)
	}
	if opts.HashPassword {
		os.Exit(runHashPasswordCLI())
	}

	fmt.Printf("Server Version: %s\n", utils.ServerVersion)
	initConfigFromOpts()

	standalone := isStandaloneMode()
	var plat *platform.Platform

	if standalone {
		log.Printf("INFO running in standalone mode (skipping world.json and OSS)")
	} else {
		if strings.TrimSpace(opts.Platform) == "" || strings.TrimSpace(opts.PlatformToken) == "" {
			log.Fatal("ERROR: --platform and --token are required (or pass --direct for standalone mode)")
		}
		log.Printf("DEBUG the world is: %s\n", config.GetConfig().GetString("world.url"))
		log.Printf("DEBUG Platform: [%s]\n", config.GetConfig().GetString("platform.name"))
		_ = os.Setenv("IKATAGO_PLATFORM_NAME", config.GetConfig().GetString("platform.name"))
		_ = os.Setenv("IKATAGO_PLATFORM_TOKEN", config.GetConfig().GetString("platform.token"))

		plat, err = getPlatformFromWorld()
		if err != nil {
			log.Fatal(err)
		}
	}

	if config.GetConfig().Sub("go") != nil || config.GetConfig().Sub("katago") != nil {
		engineType := "go"
		if katago.GetManager(&engineType) == nil {
			log.Fatal("go config seems wrong...")
		}
	}
	if config.GetConfig().Sub("gomoku") != nil {
		engineType := "gomoku"
		if katago.GetManager(&engineType) == nil {
			log.Fatal("gomoku config seems wrong...")
		}
	}

	if err := sshd.RunAsync(); err != nil {
		log.Fatal(err)
	}

	var natProvider nat.Provider
	if opts.Direct && !nat.HasRealExternalFRPConfig() {
		natProvider, err = nat.InitDirectFallback()
	} else {
		natProvider, err = nat.GetNatProvider()
	}
	if err != nil {
		_ = sshd.Shutdown()
		log.Fatal(err)
	}

	if err := natProvider.RunAsync(); err != nil {
		_ = sshd.Shutdown()
		log.Fatal(err)
	}
	sshInfo, err := natProvider.GetInfo()
	if err != nil {
		_ = sshd.Shutdown()
		log.Fatal(err)
	}

	if !standalone && plat != nil {
		oss := storage.Oss{
			BucketEndpoint:  plat.Oss.BucketEndpoint,
			BucketName:      plat.Oss.Bucket,
			AccessKeyId:     plat.Oss.Data.User.AccessKey,
			AccessKeySecret: plat.Oss.Data.User.AccessSecret,
		}
		if err := oss.Init(); err != nil {
			_ = sshd.Shutdown()
			log.Fatal("failed to init oss: ", err)
		}
		for _, sshUser := range sshd.Users {
			if err := oss.SaveUserSSHInfo(model.SSHLoginInfo{
				Host: sshInfo.Host,
				Port: sshInfo.Port,
				User: sshUser.Username,
			}); err != nil {
				_ = sshd.Shutdown()
				log.Fatal(err)
			}
		}
		_ = event.GetService().Subscribe(event.EventFRPPortChanged, func(host string, port int) {
			for _, sshUser := range sshd.Users {
				if err := oss.SaveUserSSHInfo(model.SSHLoginInfo{
					Host: host,
					Port: port,
					User: sshUser.Username,
				}); err != nil {
					log.Printf("ERROR failed to save user info to oss: %+v", err)
				}
			}
		})
	}

	fmt.Printf("\n\n")
	fmt.Printf("SSH HOST: %s\n", sshInfo.Host)
	fmt.Printf("SSH PORT: %d\n\n", sshInfo.Port)
	fmt.Printf("\n")
	fmt.Printf("Congratulations! Now ikatago-server is running successfully, waiting for your requests ...\n\n")

	if daemon.GetService().IsDaemonAvailable() {
		go daemon.GetService().StartDaemonReport()
	}
	go precache.GetService().RunPrecaches()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	sig := <-sigCh
	log.Printf("INFO received signal %v, shutting down gracefully...\n", sig)

	_ = sshd.Shutdown()
	if closer, ok := natProvider.(io.Closer); ok {
		_ = closer.Close()
	}
	katago.StopAllManagers()
	preload.GetService().Shutdown()
	utils.GetCmdManager().KillAllRunningCommandsAndWait(5 * time.Second)
	log.Printf("INFO ikatago-server stopped cleanly.\n")
}
