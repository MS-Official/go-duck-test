
package config

import (
	"fmt"
	"os"
	"time"

	"github.com/spf13/viper"
	"strings"
)

type Config struct {
	GoDuck struct {
		Name        string `mapstructure:"name"`
		Version     string `mapstructure:"version"`
		Description string `mapstructure:"description"`
		
		Server struct {
			REST struct {
				Port     int    `mapstructure:"port"`
				Protocol string `mapstructure:"protocol"`
				ApiPathPrefix string `mapstructure:"api-path-prefix"`
			} `mapstructure:"rest"`
			WS struct {
				Enabled bool `mapstructure:"enabled"`
				Port    int  `mapstructure:"port"`
			} `mapstructure:"ws"`
			GRPC struct {
				Addr       string        `mapstructure:"addr"`
				Network    string        `mapstructure:"network"`
				Timeout    time.Duration `mapstructure:"timeout"`
				WebEnabled bool          `mapstructure:"web_enabled"`
				WebPort    int           `mapstructure:"web_port"`
			} `mapstructure:"grpc"`
			CORS struct {
				AllowOrigins []string `mapstructure:"allow-origins"`
				AllowMethods []string `mapstructure:"allow-methods"`
				AllowHeaders []string `mapstructure:"allow-headers"`
			} `mapstructure:"cors"`
		} `mapstructure:"server"`

		Security struct {
			KeycloakHost            string `mapstructure:"keycloak-host"`
			KeycloakRealm           string `mapstructure:"keycloak-realm"`
			KeycloakAppClientID     string `mapstructure:"keycloak-app-client-id"`
			KeycloakAppClientSecret string `mapstructure:"keycloak-app-client-secret"`
			KeycloakServiceClientID string `mapstructure:"keycloak-service-client-id"`
			KeycloakServiceSecret   string `mapstructure:"keycloak-service-secret"`
			KeycloakAdminClientID   string `mapstructure:"keycloak-admin-client-id"`
			KeycloakAdminSecret     string `mapstructure:"keycloak-admin-secret"`
			SuperAdminRole          string `mapstructure:"super-admin-role"`
			ConfidentialMode        bool   `mapstructure:"confidential-mode"`
			CronToken               string `mapstructure:"cron-token"`
			RateLimit        struct {
				RPS   float64 `mapstructure:"rps"`
				Burst int     `mapstructure:"burst"`
			} `mapstructure:"rate-limit"`
			AccessPolicy struct {
				// CacheTTL controls how long DuckGuard ACL caches the access_policies
				// rule set in memory before re-reading it from the database. Lower
				// values shrink the cross-pod propagation window for a rule change
				// at the cost of more frequent reads; see AGENTS.md for the tradeoffs.
				CacheTTL time.Duration `mapstructure:"cache-ttl"`
			} `mapstructure:"access-policy"`
		} `mapstructure:"security"`

		Logging struct {
			Datadog struct {
				Enabled bool   `mapstructure:"enabled"`
				APIKey  string `mapstructure:"api-key"`
				Site    string `mapstructure:"site"`
				Service string `mapstructure:"service"`
			} `mapstructure:"datadog"`
		} `mapstructure:"logging"`

		Messaging struct {
			MQTT struct {
				Enabled     bool   `mapstructure:"enabled"`
				Broker      string `mapstructure:"broker"`
				ClientID    string `mapstructure:"client-id"`
				Username    string `mapstructure:"username"`
				Password    string `mapstructure:"password"`
				TopicPrefix string `mapstructure:"topic-prefix"`
				WSUrl       string `mapstructure:"ws-url"`
				WSUsername  string `mapstructure:"ws-username"`
				WSPassword  string `mapstructure:"ws-password"`
			} `mapstructure:"mqtt"`
			NATS struct {
				Enabled bool   `mapstructure:"enabled"`
				URL     string `mapstructure:"url"`
			} `mapstructure:"nats"`
		} `mapstructure:"messaging"`

		Cache struct {
			Redis struct {
				Enabled   bool          `mapstructure:"enabled"`
				Host      string        `mapstructure:"host"`
				Username  string        `mapstructure:"username"`
				Password  string        `mapstructure:"password"`
				DB        int           `mapstructure:"db"`
				TTL       time.Duration `mapstructure:"ttl"`
				KeyPrefix string        `mapstructure:"key-prefix"`
			} `mapstructure:"redis"`
			Valkey struct {
				Enabled   bool          `mapstructure:"enabled"`
				Host      string        `mapstructure:"host"`
				Username  string        `mapstructure:"username"`
				Password  string        `mapstructure:"password"`
				DB        int           `mapstructure:"db"`
				TTL       time.Duration `mapstructure:"ttl"`
				KeyPrefix string        `mapstructure:"key-prefix"`
			} `mapstructure:"valkey"`
		} `mapstructure:"cache"`

		Telemetry struct {
			OTel struct {
				Enabled      bool    `mapstructure:"enabled"`
				Endpoint     string  `mapstructure:"endpoint"`
				SamplerRatio float64 `mapstructure:"sampler-ratio"`
			} `mapstructure:"otel"`
			Metrics struct {
				PrometheusEnabled bool          `mapstructure:"prometheus-enabled"`
				StreamEnabled     bool          `mapstructure:"stream-enabled"`
				StreamInterval    time.Duration `mapstructure:"stream-interval"`
			} `mapstructure:"metrics"`
		} `mapstructure:"telemetry"`

		Resilience struct {
			CircuitBreaker struct {
				Enabled            bool `mapstructure:"enabled"`
				FailureThreshold   uint32 `mapstructure:"failure-threshold"`
				SuccessThreshold   uint32 `mapstructure:"success-threshold"`
				Timeout            time.Duration `mapstructure:"timeout"`
			} `mapstructure:"circuit-breaker"`
		} `mapstructure:"resilience"`

		Multitenancy struct {
			Enabled          bool `mapstructure:"enabled"`
			HideSiloNames    bool `mapstructure:"hide-silo-names"`
			MaxOpenConns     int  `mapstructure:"max-open-conns"`
			MaxIdleConns     int  `mapstructure:"max-idle-conns"`
			RequireRoleGrant bool `mapstructure:"require-role-grant"`
		} `mapstructure:"multitenancy"`

		Storage struct {
			S3 struct {
				Enabled   bool   `mapstructure:"enabled"`
				Bucket    string `mapstructure:"bucket"`
				Region    string `mapstructure:"region"`
				AccessKey string `mapstructure:"access-key"`
				SecretKey string `mapstructure:"secret-key"`
				Endpoint  string `mapstructure:"endpoint"`
			} `mapstructure:"s3"`
			GCS struct {
				Enabled         bool   `mapstructure:"enabled"`
				Bucket          string `mapstructure:"bucket"`
				CredentialsFile string `mapstructure:"credentials-file"`
			} `mapstructure:"gcs"`
			MinIO struct {
				Enabled   bool   `mapstructure:"enabled"`
				Bucket    string `mapstructure:"bucket"`
				Endpoint  string `mapstructure:"endpoint"`
				AccessKey string `mapstructure:"access-key"`
				SecretKey string `mapstructure:"secret-key"`
				UseSSL    bool   `mapstructure:"use-ssl"`
			} `mapstructure:"minio"`
			R2 struct {
				Enabled   bool   `mapstructure:"enabled"`
				Bucket    string `mapstructure:"bucket"`
				AccountID string `mapstructure:"account-id"`
				AccessKey string `mapstructure:"access-key"`
				SecretKey string `mapstructure:"secret-key"`
			} `mapstructure:"r2"`
			Generic struct {
				Enabled   bool   `mapstructure:"enabled"`
				Provider  string `mapstructure:"provider"`
				AccessKey string `mapstructure:"access-key"`
				SecretKey string `mapstructure:"secret-key"`
			} `mapstructure:"generic"`
			SFTP struct {
				Enabled    bool   `mapstructure:"enabled"`
				Host       string `mapstructure:"host"`
				Port       int    `mapstructure:"port"`
				Username   string `mapstructure:"username"`
				Password   string `mapstructure:"password"`
				KeyFile    string `mapstructure:"key-file"`
				RemotePath string `mapstructure:"remote-path"`
			} `mapstructure:"sftp"`
			GitHub struct {
				Enabled  bool   `mapstructure:"enabled"`
				Owner    string `mapstructure:"owner"`
				Repo     string `mapstructure:"repo"`
				Branch   string `mapstructure:"branch"`
				Path     string `mapstructure:"path"`
				Token    string `mapstructure:"token"`
				Username string `mapstructure:"username"`
				Password string `mapstructure:"password"`
			} `mapstructure:"github"`
			Azure struct {
				Enabled  bool   `mapstructure:"enabled"`
				Owner    string `mapstructure:"owner"`
				Project  string `mapstructure:"project"`
				Repo     string `mapstructure:"repo"`
				Branch   string `mapstructure:"branch"`
				Token    string `mapstructure:"token"`
			} `mapstructure:"azure"`
			Bootstrap struct {
				Enabled  bool     `mapstructure:"enabled"`
				Provider string   `mapstructure:"provider"`
				Owner    string   `mapstructure:"owner"`
				Project  string   `mapstructure:"project"`
				Repo     string   `mapstructure:"repo"`
				Branch   string   `mapstructure:"branch"`
				Username string   `mapstructure:"username"`
				Token    string   `mapstructure:"token"`
				Files    []string `mapstructure:"files"`
			} `mapstructure:"bootstrap"`
		} `mapstructure:"storage"`

		Elasticsearch struct {
			Enabled     bool     `mapstructure:"enabled"`
			Addresses   []string `mapstructure:"addresses"`
			Username    string   `mapstructure:"username"`
			Password    string   `mapstructure:"password"`
			AutoSync    bool     `mapstructure:"auto_sync"`
			IndexPrefix string   `mapstructure:"index_prefix"`
		} `mapstructure:"elasticsearch"`

		Datasource struct {
			PrimaryKeyType           string        `mapstructure:"primary-key-type"`
			PrimaryKeyPrefix         string        `mapstructure:"primary-key-prefix"`
			PrimaryKeySuffix         string        `mapstructure:"primary-key-suffix"`
			PrimaryKeyPrefixPosition string        `mapstructure:"primary-key-prefix-position"`
			Host              string        `mapstructure:"host"`
			Port              int           `mapstructure:"port"`
			Username          string        `mapstructure:"username"`
			Password          string        `mapstructure:"password"`
			Database          string        `mapstructure:"database"`
			SSLMode           string        `mapstructure:"ssl-mode"`
			PgBouncer         bool          `mapstructure:"pgbouncer"`
			MaxOpenConns      int           `mapstructure:"max-open-conns"`
			MaxIdleConns      int           `mapstructure:"max-idle-conns"`
			ConnMaxLifetime   time.Duration `mapstructure:"conn-max-lifetime"`
			MigrationsEnabled bool          `mapstructure:"migrations-enabled"`

			MongoDB struct {
				Enabled  bool   `mapstructure:"enabled"`
				URI      string `mapstructure:"uri"`
				Database string `mapstructure:"database"`
			} `mapstructure:"mongodb"`
		} `mapstructure:"datasource"`
		Serverless struct {
			Enabled  bool   `mapstructure:"enabled"`
			Provider string `mapstructure:"provider"`
		} `mapstructure:"serverless"`
		Integrations struct {
			WSO2 struct {
				Enabled             bool     `mapstructure:"enabled"`
				PublisherURL        string   `mapstructure:"publisher-url"`
				ClientID            string   `mapstructure:"client-id"`
				ClientSecret        string   `mapstructure:"client-secret"`
				GatewayEnvironments []string `mapstructure:"gateway-environments"`
			} `mapstructure:"wso2"`
		} `mapstructure:"integrations"`
		AI struct {
			LLM struct {
				Provider string `mapstructure:"provider"`
				OpenAI struct {
					APIKey string `mapstructure:"api-key"`
					Model  string `mapstructure:"model"`
				} `mapstructure:"openai"`
				Ollama struct {
					Endpoint string `mapstructure:"endpoint"`
					Model    string `mapstructure:"model"`
				} `mapstructure:"ollama"`
				Cloudflare struct {
					AccountID string `mapstructure:"account-id"`
					APIToken  string `mapstructure:"api-token"`
					Model     string `mapstructure:"model"`
				} `mapstructure:"cloudflare"`
			} `mapstructure:"llm"`
		} `mapstructure:"ai"`
		Webhooks struct {
			Enabled bool `mapstructure:"enabled"`
			RetryLimit int `mapstructure:"retry-limit"`
		} `mapstructure:"webhooks"`
	} `mapstructure:"go-duck"`
	Environment struct {
		ActiveProfile string `mapstructure:"active_profile"`
	} `mapstructure:"environment"`
}

var AppConfig *Config

func LoadConfig() (*Config, error) {
	v := viper.New()

	profile := os.Getenv("GO_PROFILE")
	if profile == "" {
		profile = "dev"
	}

	v.SetConfigName(fmt.Sprintf("application-%s", profile))
	v.SetConfigType("yml")
	v.AddConfigPath(".")

	// Default values
	v.SetDefault("go-duck.server.rest.port", 8080)
	v.SetDefault("go-duck.server.rest.protocol", "json")
	v.SetDefault("go-duck.server.rest.api-path-prefix", "/go-duck-hybrid-test/api")
	v.SetDefault("go-duck.server.ws.enabled", true)
	v.SetDefault("go-duck.server.ws.port", 9001)
	v.SetDefault("go-duck.security.cron-token", "change-me-in-production-123456")
	v.SetDefault("go-duck.security.rate-limit.rps", 100.0)
	v.SetDefault("go-duck.security.rate-limit.burst", 200)
	v.SetDefault("go-duck.security.access-policy.cache-ttl", "30s")
	v.SetDefault("go-duck.logging.datadog.enabled", false)
	v.SetDefault("go-duck.logging.datadog.site", "datadoghq.com")
	v.SetDefault("go-duck.messaging.mqtt.enabled", false)
	v.SetDefault("go-duck.messaging.mqtt.topic-prefix", "go-duck/events")
	v.SetDefault("go-duck.messaging.nats.enabled", false)
	v.SetDefault("go-duck.messaging.nats.url", "nats://localhost:4222")
	v.SetDefault("go-duck.cache.redis.enabled", false)
	v.SetDefault("go-duck.cache.redis.ttl", "10m")
	v.SetDefault("go-duck.cache.redis.key-prefix", "")
	v.SetDefault("go-duck.cache.valkey.enabled", false)
	v.SetDefault("go-duck.cache.valkey.ttl", "10m")
	v.SetDefault("go-duck.cache.valkey.key-prefix", "")
	v.SetDefault("go-duck.telemetry.otel.enabled", false)
	v.SetDefault("go-duck.telemetry.otel.endpoint", "localhost:4317")
	v.SetDefault("go-duck.telemetry.otel.sampler-ratio", 1.0)
	v.SetDefault("go-duck.telemetry.metrics.prometheus-enabled", true)
	v.SetDefault("go-duck.telemetry.metrics.stream-enabled", true)
	v.SetDefault("go-duck.telemetry.metrics.stream-interval", "1s")
	v.SetDefault("go-duck.server.grpc.addr", ":9000")
	v.SetDefault("go-duck.server.grpc.network", "tcp")
	v.SetDefault("go-duck.server.grpc.timeout", "1s")
	v.SetDefault("go-duck.server.grpc.web_enabled", false)
	v.SetDefault("go-duck.server.grpc.web_port", 9090)
	v.SetDefault("go-duck.resilience.circuit-breaker.enabled", true)
	v.SetDefault("go-duck.resilience.circuit-breaker.failure-threshold", 5)
	v.SetDefault("go-duck.resilience.circuit-breaker.timeout", "60s")
	v.SetDefault("go-duck.storage.s3.enabled", false)
	v.SetDefault("go-duck.storage.gcs.enabled", false)
	v.SetDefault("go-duck.storage.minio.enabled", false)
	v.SetDefault("go-duck.storage.r2.enabled", false)
	v.SetDefault("go-duck.storage.generic.enabled", false)
	v.SetDefault("go-duck.storage.sftp.enabled", false)
	v.SetDefault("go-duck.storage.sftp.port", 22)
	v.SetDefault("go-duck.storage.github.enabled", false)
	v.SetDefault("go-duck.storage.github.branch", "main")
	v.SetDefault("go-duck.storage.azure.enabled", false)
	v.SetDefault("go-duck.storage.azure.branch", "main")
	v.SetDefault("go-duck.storage.bootstrap.enabled", false)
	v.SetDefault("go-duck.storage.bootstrap.provider", "github")
	v.SetDefault("go-duck.storage.bootstrap.project", "")
	v.SetDefault("go-duck.storage.bootstrap.branch", "main")
	v.SetDefault("go-duck.elasticsearch.enabled", false)
	v.SetDefault("go-duck.elasticsearch.addresses", []string{"http://localhost:9200"})
	v.SetDefault("go-duck.elasticsearch.index_prefix", "go_duck_")
	v.SetDefault("go-duck.elasticsearch.auto_sync", true)
	v.SetDefault("go-duck.serverless.enabled", false)
	v.SetDefault("go-duck.serverless.provider", "aws")
	v.SetDefault("go-duck.datasource.mongodb.enabled", false)
	v.SetDefault("go-duck.datasource.mongodb.uri", "mongodb://localhost:27017")
	v.SetDefault("go-duck.datasource.migrations-enabled", true)
	v.SetDefault("go-duck.integrations.wso2.enabled", false)
	v.SetDefault("go-duck.integrations.wso2.publisher-url", "https://localhost:9443/api/am/publisher/v3")
	v.SetDefault("go-duck.integrations.wso2.gateway-environments", []string{"Production", "Sandbox"})
	v.SetDefault("go-duck.ai.llm.provider", "openai")
	v.SetDefault("go-duck.ai.llm.openai.model", "gpt-4o")
	v.SetDefault("go-duck.ai.llm.ollama.endpoint", "http://localhost:11434")
	v.SetDefault("go-duck.ai.llm.ollama.model", "llama3")
	v.SetDefault("go-duck.ai.llm.cloudflare.model", "@cf/meta/llama-3-8b-instruct")
	v.SetDefault("go-duck.webhooks.enabled", false)
	v.SetDefault("go-duck.webhooks.retry-limit", 3)

	v.AutomaticEnv()
	v.SetEnvKeyReplacer(strings.NewReplacer(".", "_", "-", "_"))

	if err := v.ReadInConfig(); err != nil {
		if _, ok := err.(viper.ConfigFileNotFoundError); !ok {
			return nil, err
		}
		// Continue with defaults if file is not found
	}

	// Explicitly bind core security environment variables so they apply even if keys are absent from YAML
	v.BindEnv("go-duck.security.keycloak-host", "GO_DUCK_SECURITY_KEYCLOAK_HOST")
	v.BindEnv("go-duck.security.keycloak-realm", "GO_DUCK_SECURITY_KEYCLOAK_REALM")
	v.BindEnv("go-duck.security.keycloak-app-client-id", "GO_DUCK_SECURITY_KEYCLOAK_APP_CLIENT_ID")
	v.BindEnv("go-duck.security.keycloak-app-client-secret", "GO_DUCK_SECURITY_KEYCLOAK_APP_CLIENT_SECRET")

	// Force Viper to bind environment variables for all nested keys found in the config file.
	// This fixes the issue where Viper's Unmarshal ignores env vars for nested structs.
	for _, key := range v.AllKeys() {
		envKey := strings.ToUpper(strings.ReplaceAll(strings.ReplaceAll(key, ".", "_"), "-", "_"))
		v.BindEnv(key, envKey)
	}

	var config Config
	if err := v.Unmarshal(&config); err != nil {
		return nil, err
	}
	AppConfig = &config

	return &config, nil
}

func GetConfig() *Config {
	return AppConfig
}

func (c *Config) GetDSN() string {
	ds := c.GoDuck.Datasource
	sslMode := "disable"
	if ds.SSLMode != "" {
		sslMode = ds.SSLMode
	}
	dsn := fmt.Sprintf("host=%s user=%s password=%s dbname=%s port=%d sslmode=%s",
		ds.Host, ds.Username, ds.Password, ds.Database, ds.Port, sslMode)
	if ds.PgBouncer {
		dsn = dsn + " statement_cache_mode=describe"
	}
	return dsn
}

func (c *Config) GetMongoURI() string {
	return c.GoDuck.Datasource.MongoDB.URI
}
