package conf

import (
	"os"
	"strconv"
	"strings"
	"time"
)

type Bootstrap struct {
	Server Server
	Data   Data
	Auth   Auth
	App    App
}

type App struct {
	RunMode         string
	Env             string
	RegistryEnabled bool
	ConsulAddr      string
	AccountEndpoint string
	MarketEndpoint  string
	FeedEndpoint    string
	TradeEndpoint   string
}

type Server struct {
	HTTP Network
	GRPC Network
}

type Network struct {
	Addr    string
	Timeout time.Duration
}

type Data struct {
	Mode                 string
	MySQL                string
	Redis                string
	KafkaBrokers         []string
	Elastic              []string
	KafkaEnabled         bool
	KafkaConsumerEnabled bool
	OutboxWorkerEnabled  bool
	ElasticEnabled       bool
}

type Auth struct {
	JWTSecret       string
	AccessTokenTTL  time.Duration
	RefreshTokenTTL time.Duration
	Required        bool
	AdminEmails     map[string]struct{}
	AdminUserIDs    map[int64]struct{}
}

func Load(service string) *Bootstrap {
	baseHTTP := envInt("CAMPUSLINK_HTTP_PORT", defaultHTTPPort(service))
	baseGRPC := envInt("CAMPUSLINK_GRPC_PORT", defaultGRPCPort(service))
	return &Bootstrap{
		Server: Server{
			HTTP: Network{Addr: ":" + strconv.Itoa(baseHTTP), Timeout: 3 * time.Second},
			GRPC: Network{Addr: ":" + strconv.Itoa(baseGRPC), Timeout: 3 * time.Second},
		},
		Data: Data{
			Mode:                 env("CAMPUSLINK_DATA_MODE", "memory"),
			MySQL:                env("CAMPUSLINK_MYSQL_DSN", "campuslink:campuslink@tcp(127.0.0.1:3306)/campuslink?parseTime=true"),
			Redis:                env("CAMPUSLINK_REDIS_ADDR", "127.0.0.1:6379"),
			KafkaBrokers:         []string{env("CAMPUSLINK_KAFKA_ADDR", "127.0.0.1:9092")},
			Elastic:              []string{env("CAMPUSLINK_ES_ADDR", "http://127.0.0.1:9200")},
			KafkaEnabled:         envBool("CAMPUSLINK_KAFKA_ENABLED", false),
			KafkaConsumerEnabled: envBool("CAMPUSLINK_KAFKA_CONSUMER_ENABLED", false),
			OutboxWorkerEnabled:  envBool("CAMPUSLINK_OUTBOX_WORKER_ENABLED", true),
			ElasticEnabled:       envBool("CAMPUSLINK_ES_ENABLED", true),
		},
		Auth: Auth{
			JWTSecret:       env("CAMPUSLINK_JWT_SECRET", "dev-secret-change-me"),
			AccessTokenTTL:  2 * time.Hour,
			RefreshTokenTTL: 7 * 24 * time.Hour,
			Required:        envBool("CAMPUSLINK_AUTH_REQUIRED", false),
			AdminEmails:     envSet("CAMPUSLINK_ADMIN_EMAILS"),
			AdminUserIDs:    envInt64Set("CAMPUSLINK_ADMIN_USER_IDS"),
		},
		App: App{
			RunMode:         env("CAMPUSLINK_RUN_MODE", "monolith"),
			Env:             env("CAMPUSLINK_ENV", "dev"),
			RegistryEnabled: envBool("CAMPUSLINK_REGISTRY_ENABLED", false),
			ConsulAddr:      env("CAMPUSLINK_CONSUL_ADDR", "127.0.0.1:8500"),
			AccountEndpoint: env("CAMPUSLINK_ACCOUNT_ENDPOINT", "discovery:///campuslink.account"),
			MarketEndpoint:  env("CAMPUSLINK_MARKET_ENDPOINT", "discovery:///campuslink.market"),
			FeedEndpoint:    env("CAMPUSLINK_FEED_ENDPOINT", "discovery:///campuslink.feed"),
			TradeEndpoint:   env("CAMPUSLINK_TRADE_ENDPOINT", "discovery:///campuslink.trade"),
		},
	}
}

func envSet(key string) map[string]struct{} {
	out := make(map[string]struct{})
	for _, item := range strings.Split(os.Getenv(key), ",") {
		item = strings.TrimSpace(strings.ToLower(item))
		if item != "" {
			out[item] = struct{}{}
		}
	}
	return out
}

func envInt64Set(key string) map[int64]struct{} {
	out := make(map[int64]struct{})
	for _, item := range strings.Split(os.Getenv(key), ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		if n, err := strconv.ParseInt(item, 10, 64); err == nil {
			out[n] = struct{}{}
		}
	}
	return out
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envInt(key string, fallback int) int {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return fallback
	}
	return n
}

func envBool(key string, fallback bool) bool {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return fallback
	}
	return b
}

func defaultHTTPPort(service string) int {
	switch service {
	case "account-service":
		return 8101
	case "market-service":
		return 8102
	case "feed-service":
		return 8103
	case "trade-service":
		return 8104
	default:
		return 8080
	}
}

func defaultGRPCPort(service string) int {
	switch service {
	case "account-service":
		return 9101
	case "market-service":
		return 9102
	case "feed-service":
		return 9103
	case "trade-service":
		return 9104
	default:
		return 9000
	}
}
