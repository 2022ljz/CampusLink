package app

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"strings"
	"time"

	accountv1 "campuslink/api/account/v1"
	feedv1 "campuslink/api/feed/v1"
	marketv1 "campuslink/api/market/v1"
	tradev1 "campuslink/api/trade/v1"
	"campuslink/internal/biz"
	"campuslink/internal/conf"
	"campuslink/internal/data"
	"campuslink/internal/pkg/auth"
	"campuslink/internal/pkg/metrics"
	"campuslink/internal/pkg/ratelimit"
	"campuslink/internal/pkg/rpclog"
	"campuslink/internal/pkg/trace"
	"campuslink/internal/service"
	consul "github.com/go-kratos/kratos/contrib/registry/consul/v2"

	"github.com/go-kratos/kratos/v2"
	"github.com/go-kratos/kratos/v2/log"
	"github.com/go-kratos/kratos/v2/middleware/logging"
	"github.com/go-kratos/kratos/v2/middleware/recovery"
	kgrpc "github.com/go-kratos/kratos/v2/transport/grpc"
	khttp "github.com/go-kratos/kratos/v2/transport/http"
	"github.com/hashicorp/consul/api"
	"google.golang.org/grpc"
)

func New(serviceName string) *kratos.App {
	cfg := conf.Load(serviceName)
	registryName := registryName(serviceName)
	logger := log.With(log.NewStdLogger(os.Stdout), "service", registryName, "env", cfg.App.Env, "ts", log.DefaultTimestamp, "caller", log.DefaultCaller)

	jwt := auth.NewManager(cfg.Auth.JWTSecret)
	metricCollector := metrics.NewCollector()
	if strings.EqualFold(cfg.App.RunMode, "micro") && serviceName == "gateway-service" {
		return newMicroGateway(serviceName, registryName, cfg, jwt, metricCollector, logger)
	}

	repos, cleanup := newRepos(cfg)
	accountUC := biz.NewAccountUsecase(repos.account, repos.audit, jwt, cfg.Auth, repos.events)
	marketUC := biz.NewMarketUsecase(repos.market, repos.account, repos.audit, repos.events)
	feedUC := biz.NewFeedUsecase(repos.feed, repos.market, repos.events, repos.weights)
	tradeUC := biz.NewTradeUsecase(repos.trade, repos.market, repos.account, repos.audit, repos.events, repos.offers)

	accountSvc := service.NewAccountService(accountUC)
	marketSvc := service.NewMarketService(marketUC)
	feedSvc := service.NewFeedService(feedUC)
	tradeSvc := service.NewTradeService(tradeUC)

	httpSrv := khttp.NewServer(
		khttp.Address(cfg.Server.HTTP.Addr),
		khttp.Timeout(cfg.Server.HTTP.Timeout),
		khttp.Middleware(recovery.Recovery(), trace.Server(), auth.Server(jwt, auth.MiddlewareOption{Required: cfg.Auth.Required}), metricCollector.Server(), logging.Server(logger)),
	)
	grpcSrv := kgrpc.NewServer(
		kgrpc.Address(cfg.Server.GRPC.Addr),
		kgrpc.Timeout(cfg.Server.GRPC.Timeout),
		kgrpc.Middleware(recovery.Recovery(), trace.Server(), auth.Server(jwt, auth.MiddlewareOption{Required: cfg.Auth.Required}), metricCollector.Server(), logging.Server(logger)),
	)
	httpSrv.HandleFunc("/metrics", metricCollector.Handler)
	registerHealthz(httpSrv, registryName)

	registerLocal(serviceName, httpSrv, grpcSrv, accountSvc, marketSvc, feedSvc, tradeSvc)

	opts := []kratos.Option{
		kratos.ID(serviceName),
		kratos.Name(registryName),
		kratos.Logger(logger),
		kratos.BeforeStop(func(context.Context) error {
			cleanup()
			return nil
		}),
		kratos.Server(httpSrv, grpcSrv),
	}
	if cfg.App.RegistryEnabled && serviceName != "gateway-service" {
		opts = append(opts, kratos.Registrar(mustConsulRegistry(cfg)))
	}
	return kratos.New(opts...)
}

type repoSet struct {
	account biz.AccountRepo
	market  biz.MarketRepo
	feed    biz.FeedRepo
	trade   biz.TradeRepo
	audit   biz.AdminAuditRepo
	weights biz.FeedRankWeightRepo
	events  biz.EventPublisher
	offers  biz.OfferLimiter
}

func newRepos(cfg *conf.Bootstrap) (repoSet, func()) {
	mode := strings.ToLower(cfg.Data.Mode)
	if mode != "mysql" && mode != "infra" {
		mem := data.NewMemoryData()
		return repoSet{
			account: mem,
			market:  mem,
			feed:    mem,
			trade:   mem,
			audit:   mem,
			weights: nil,
			events:  mem,
			offers:  ratelimit.NewSlidingWindow(10, time.Minute),
		}, func() {}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	db, err := data.OpenMySQL(ctx, cfg.Data.MySQL)
	if err != nil {
		panic(err)
	}
	if cfg.Data.KafkaEnabled || cfg.Data.KafkaConsumerEnabled {
		if err := data.PingKafka(ctx, cfg.Data.KafkaBrokers); err != nil {
			panic(err)
		}
	}
	mysqlData := data.NewMySQLData(db)
	publisher := data.NewOutboxPublisher(db, cfg.Data.KafkaBrokers, cfg.Data.KafkaEnabled)
	marketRepo := biz.MarketRepo(mysqlData)
	feedRepo := biz.FeedRepo(mysqlData)
	var weightRepo biz.FeedRankWeightRepo
	offerLimiter := biz.OfferLimiter(ratelimit.NewSlidingWindow(10, time.Minute))
	var workerCancel context.CancelFunc
	var consumerCancel context.CancelFunc
	var consumer *data.KafkaConsumer
	handlers := make([]data.EventHandler, 0, 1)

	if cfg.Data.ElasticEnabled && len(cfg.Data.Elastic) > 0 {
		es := data.NewElasticsearchIndex(cfg.Data.Elastic[0])
		if err := es.Ping(ctx); err != nil {
			panic(err)
		}
		_ = es.EnsureItemsIndex(ctx)
		_ = es.EnsurePurchaseRequestsIndex(ctx)
		itemIndexHandler := data.NewItemIndexHandler(mysqlData, es)
		handlers = append(handlers, itemIndexHandler)
		publisher.RegisterHandler(itemIndexHandler)
		marketRepo = data.NewESMarketRepo(mysqlData, es)
	}

	if cfg.Data.OutboxWorkerEnabled {
		workerCtx, cancel := context.WithCancel(context.Background())
		workerCancel = cancel
		go publisher.Run(workerCtx, 2*time.Second, 100)
	}
	if cfg.Data.KafkaConsumerEnabled && len(handlers) > 0 {
		consumerCtx, cancel := context.WithCancel(context.Background())
		consumerCancel = cancel
		consumer = data.NewKafkaConsumer(db, cfg.Data.KafkaBrokers, "campuslink-indexer", handlers...)
		consumer.Run(consumerCtx, "item-events")
	}

	rdb := data.NewRedisClient(cfg.Data.Redis)
	redisOK := rdb.Ping(ctx).Err() == nil
	if redisOK {
		redisFeedRepo := data.NewRedisFeedRepo(mysqlData, rdb)
		feedRepo = redisFeedRepo
		offerLimiter = data.NewRedisOfferLimiter(rdb, 10, time.Minute)
		weightRepo = redisFeedRepo
	} else {
		_ = rdb.Close()
		panic("redis is required in infra data mode")
	}

	return repoSet{
			account: mysqlData,
			market:  marketRepo,
			feed:    feedRepo,
			trade:   mysqlData,
			audit:   mysqlData,
			weights: weightRepo,
			events:  publisher,
			offers:  offerLimiter,
		}, func() {
			if workerCancel != nil {
				workerCancel()
			}
			if consumerCancel != nil {
				consumerCancel()
			}
			if consumer != nil {
				_ = consumer.Close()
			}
			if rdb != nil {
				_ = rdb.Close()
			}
			_ = mysqlData.Close()
		}
}

func newMicroGateway(serviceName, registryName string, cfg *conf.Bootstrap, jwt *auth.Manager, metricCollector *metrics.Collector, logger log.Logger) *kratos.App {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	discovery := mustConsulRegistry(cfg)
	conns := make([]*grpc.ClientConn, 0, 4)
	dial := func(endpoint string) *grpc.ClientConn {
		cc, err := kgrpc.DialInsecure(ctx,
			kgrpc.WithEndpoint(endpoint),
			kgrpc.WithDiscovery(discovery),
			kgrpc.WithTimeout(3*time.Second),
			kgrpc.WithMiddleware(trace.Server(), rpclog.Client(registryName, logger)),
		)
		if err != nil {
			panic(err)
		}
		conns = append(conns, cc)
		return cc
	}

	accountProxy := service.NewAccountProxy(accountv1.NewAccountClient(dial(cfg.App.AccountEndpoint)))
	marketProxy := service.NewMarketProxy(marketv1.NewMarketClient(dial(cfg.App.MarketEndpoint)))
	feedProxy := service.NewFeedProxy(feedv1.NewFeedClient(dial(cfg.App.FeedEndpoint)))
	tradeProxy := service.NewTradeProxy(tradev1.NewTradeClient(dial(cfg.App.TradeEndpoint)))

	httpSrv := khttp.NewServer(
		khttp.Address(cfg.Server.HTTP.Addr),
		khttp.Timeout(cfg.Server.HTTP.Timeout),
		khttp.Middleware(recovery.Recovery(), trace.Server(), auth.Server(jwt, auth.MiddlewareOption{Required: cfg.Auth.Required}), metricCollector.Server(), logging.Server(logger)),
	)
	grpcSrv := kgrpc.NewServer(
		kgrpc.Address(cfg.Server.GRPC.Addr),
		kgrpc.Timeout(cfg.Server.GRPC.Timeout),
		kgrpc.Middleware(recovery.Recovery(), trace.Server(), auth.Server(jwt, auth.MiddlewareOption{Required: cfg.Auth.Required}), metricCollector.Server(), logging.Server(logger)),
	)
	httpSrv.HandleFunc("/metrics", metricCollector.Handler)
	registerHealthz(httpSrv, registryName)
	registerGatewayHTTP(httpSrv, accountProxy, marketProxy, feedProxy, tradeProxy)

	return kratos.New(
		kratos.ID(serviceName),
		kratos.Name(registryName),
		kratos.Logger(logger),
		kratos.BeforeStop(func(context.Context) error {
			for _, cc := range conns {
				_ = cc.Close()
			}
			return nil
		}),
		kratos.Server(httpSrv, grpcSrv),
	)
}

func registerLocal(serviceName string, httpSrv *khttp.Server, grpcSrv *kgrpc.Server, accountSvc *service.AccountService, marketSvc *service.MarketService, feedSvc *service.FeedService, tradeSvc *service.TradeService) {
	if serviceName == "gateway-service" || serviceName == "account-service" {
		accountv1.RegisterAccountHTTPServer(httpSrv, accountSvc)
		accountv1.RegisterAccountServer(grpcSrv, accountSvc)
	}
	if serviceName == "gateway-service" || serviceName == "market-service" {
		marketv1.RegisterMarketHTTPServer(httpSrv, marketSvc)
		marketv1.RegisterMarketServer(grpcSrv, marketSvc)
	}
	if serviceName == "gateway-service" || serviceName == "feed-service" {
		feedv1.RegisterFeedHTTPServer(httpSrv, feedSvc)
		feedv1.RegisterFeedServer(grpcSrv, feedSvc)
	}
	if serviceName == "gateway-service" || serviceName == "trade-service" {
		tradev1.RegisterTradeHTTPServer(httpSrv, tradeSvc)
		tradev1.RegisterTradeServer(grpcSrv, tradeSvc)
	}
}

func registerGatewayHTTP(httpSrv *khttp.Server, accountSvc accountv1.AccountHTTPServer, marketSvc marketv1.MarketHTTPServer, feedSvc feedv1.FeedHTTPServer, tradeSvc tradev1.TradeHTTPServer) {
	accountv1.RegisterAccountHTTPServer(httpSrv, accountSvc)
	marketv1.RegisterMarketHTTPServer(httpSrv, marketSvc)
	feedv1.RegisterFeedHTTPServer(httpSrv, feedSvc)
	tradev1.RegisterTradeHTTPServer(httpSrv, tradeSvc)
}

func registerHealthz(httpSrv *khttp.Server, name string) {
	httpSrv.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{"service": name, "status": "ok"})
	})
}

func mustConsulRegistry(cfg *conf.Bootstrap) *consul.Registry {
	c := api.DefaultConfig()
	c.Address = cfg.App.ConsulAddr
	client, err := api.NewClient(c)
	if err != nil {
		panic(err)
	}
	return consul.New(client, consul.WithHealthCheck(true), consul.WithHeartbeat(true))
}

func registryName(serviceName string) string {
	switch serviceName {
	case "account-service":
		return "campuslink.account"
	case "market-service":
		return "campuslink.market"
	case "feed-service":
		return "campuslink.feed"
	case "trade-service":
		return "campuslink.trade"
	default:
		return "campuslink.gateway"
	}
}
