// Copyright The Prometheus Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"crypto/tls"
	"fmt"
	"log/slog"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/signal"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/alecthomas/kingpin/v2"
	"github.com/prometheus/client_golang/prometheus"
	prometheuscollectors "github.com/prometheus/client_golang/prometheus/collectors"
	versioncollector "github.com/prometheus/client_golang/prometheus/collectors/version"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/prometheus/common/promslog"
	"github.com/prometheus/common/promslog/flag"
	"github.com/prometheus/common/version"
	"github.com/prometheus/exporter-toolkit/web"
	"github.com/shatteredsilicon/postgres_exporter/collector"
	"github.com/shatteredsilicon/postgres_exporter/config"
	"github.com/shatteredsilicon/postgres_exporter/exporter"
	"go.yaml.in/yaml/v2"
	"golang.org/x/crypto/bcrypt"
	"gopkg.in/ini.v1"
)

var (
	configFile = kingpin.Flag("config.file", "Postgres exporter configuration file.").Default("postgres_exporter.yml").String()

	configPath = kingpin.Flag(
		"config",
		"Path of config file",
	).Default("/opt/ss/ssm-client/postgres_exporter.conf").String()

	listenAddress = kingpin.Flag(
		"web.listen-address",
		"Address to listen on for web interface and telemetry.",
	).Default("").Envar("PG_EXPORTER_WEB_LISTEN_ADDRESS").Strings()

	metricsPath = kingpin.Flag(
		"web.telemetry-path",
		"Path under which to expose metrics.",
	).Default("/metrics").Envar("PG_EXPORTER_WEB_TELEMETRY_PATH").String()

	webAuthFile     = kingpin.Flag("web.auth-file", "Path to YAML file with server_user, server_password keys for HTTP Basic authentication.").String()
	webConfigFile   = kingpin.Flag("web.config.file", "Path to prometheus web config file (YAML).").Default("/opt/ss/ssm-client/postgres_exporter.yml").String()
	tlsMinVersion   = kingpin.Flag("web.tls-min-version", "Minimum TLS version that is acceptable.").String()
	tlsMaxVersion   = kingpin.Flag("web.tls-max-version", "Maximum TLS version that is acceptable.").String()
	tlsCipherSuites = kingpin.Flag(
		"web.tls-cipher-suites",
		"A list of enabled TLS 1.0–1.2 cipher suites. Check full list at https://github.com/golang/go/blob/master/src/crypto/tls/cipher_suites.go",
	).Strings()
	sslCertFile = kingpin.Flag(
		"web.ssl-cert-file",
		"Path to SSL certificate file.",
	).String()
	sslKeyFile = kingpin.Flag(
		"web.ssl-key-file",
		"Path to SSL key file.",
	).String()
	systemdSocket = kingpin.Flag(
		"web.systemd-socket",
		"Use systemd socket activation listeners instead of port listeners (Linux only).",
	).Bool()

	disableDefaultMetrics = kingpin.Flag(
		"disable-default-metrics",
		"Do not include default metrics.",
	).Default("false").Envar("PG_EXPORTER_DISABLE_DEFAULT_METRICS").Bool()
	autoDiscoverDatabases = kingpin.Flag(
		"auto-discover-databases",
		"Whether to discover the databases on a server dynamically. (DEPRECATED)",
	).Default("false").Envar("PG_EXPORTER_AUTO_DISCOVER_DATABASES").Bool()
	autoDiscoverDatabasesMaxConcurrency = kingpin.Flag(
		"auto-discover-databases.max-concurrency",
		"Maximum number of discovered databases to scrape concurrently in a single scrape.",
	).Default(fmt.Sprintf("%d", config.DefaultAutoDiscoverDatabasesMaxConcurrency)).Int()

	queriesPath = kingpin.Flag(
		"extend.query-path",
		"Path to custom queries to run. (DEPRECATED)",
	).Default("").Envar("PG_EXPORTER_EXTEND_QUERY_PATH").String()

	onlyDumpMaps = kingpin.Flag(
		"dumpmaps",
		"Do not run, simply dump the maps.",
	).Bool()

	constantLabelsList = kingpin.Flag(
		"constantLabels",
		"A list of label=value separated by comma(,). (DEPRECATED)",
	).Default("").Envar("PG_EXPORTER_CONSTANT_LABELS").String()
	excludeDatabases = kingpin.Flag(
		"exclude-databases",
		"A list of databases to remove when autoDiscoverDatabases is enabled (DEPRECATED)",
	).Default("").Envar("PG_EXPORTER_EXCLUDE_DATABASES").String()
	includeDatabases = kingpin.Flag(
		"include-databases",
		"A list of databases to include when autoDiscoverDatabases is enabled (DEPRECATED)",
	).Default("").Envar("PG_EXPORTER_INCLUDE_DATABASES").String()
	metricPrefix = kingpin.Flag(
		"metric-prefix",
		"A metric prefix can be used to have non-default (not \"pg\") prefixes for each of the metrics",
	).Default("pg").Envar("PG_EXPORTER_METRIC_PREFIX").String()
	collectionTimeout = kingpin.Flag(
		"collection-timeout",
		"Timeout for collecting the statistics when the database is slow",
	).Default("1m").Envar("PG_EXPORTER_COLLECTION_TIMEOUT").String()
	wrapLargeCounters = kingpin.Flag(
		"wrap-large-counters",
		"Wrap 64-bit counters at 2^53 to avoid floating point rounding.",
	).Default("true").Bool()
	longRunningTransactionsThreshold = kingpin.Flag(
		"collector.long_running_transactions.threshold",
		"Minimum transaction duration to consider long running.",
	).Default(config.DefaultLongRunningTransactionsThreshold.String()).Duration()
	datasourceURI      = kingpin.Flag("datasource.uri", "Data source URI, in host:port/dbname form.").Default("").String()
	datasourceURIFile  = kingpin.Flag("datasource.uri-file", "Path to a file containing the data source URI. Takes precedence over datasource.uri.").Default("").String()
	datasourceUserFile = kingpin.Flag("datasource.user-file", "Path to a file containing the data source user name.").Default("").String()
	datasourcePassFile = kingpin.Flag("datasource.pass-file", "Path to a file containing the data source password.").Default("").String()

	_ = kingpin.Flag("c", "").Hidden().Short('c').Action(convertFlagAction('c')).Strings()
	_ = kingpin.Flag("w", "").Hidden().Short('w').Action(convertFlagAction('w')).Strings()
	_ = kingpin.Flag("e", "").Hidden().Short('e').Action(convertFlagAction('e')).Strings()
	_ = kingpin.Flag("t", "").Hidden().Short('t').Action(convertFlagAction('t')).Strings()

	logger              = promslog.NewNopLogger()
	collectorFlags      = newCollectorFlags()
	statStatementsFlags = newPGStatStatementsFlags()
)

// The name of the exporter.
const exporterName = "postgres_exporter"

var cfg = new(conf)
var setByUserMap = make(map[string]bool)

func init() {
	kingpin.CommandLine.PreAction(setByUserFlagAction())
}

func setByUserFlagAction() func(ctx *kingpin.ParseContext) error {
	executed := false

	return func(pc *kingpin.ParseContext) error {
		if executed {
			return nil
		}

		for _, elem := range pc.Elements {
			if elem.Clause == nil {
				continue
			}

			flagClause, ok := elem.Clause.(*kingpin.FlagClause)
			if !ok || flagClause == nil {
				continue
			}

			setByUserMap[flagClause.Model().Name] = true
		}

		executed = true
		return nil
	}
}

type collectorFlagSet map[string]*bool

type pgStatStatementsFlags struct {
	includeQuery     *bool
	queryLength      *uint
	limit            *uint
	excludeDatabases *string
	excludeUsers     *string
}

func newCollectorFlags() collectorFlagSet {
	defaults := config.DefaultCollectorConfig()
	names := make([]string, 0, len(defaults))
	for name := range defaults {
		names = append(names, name)
	}
	sort.Strings(names)

	flags := make(collectorFlagSet, len(defaults))
	for _, name := range names {
		helpDefaultState := "disabled"
		if defaults[name] {
			helpDefaultState = "enabled"
		}
		flags[name] = kingpin.Flag(
			"collector."+name,
			fmt.Sprintf("Enable the %s collector (default: %s).", name, helpDefaultState),
		).Default(fmt.Sprintf("%v", defaults[name])).Bool()
	}
	return flags
}

func newPGStatStatementsFlags() pgStatStatementsFlags {
	return pgStatStatementsFlags{
		includeQuery: kingpin.Flag(
			"collector.stat_statements.include_query",
			"Enable selecting statement query together with queryId. (default: disabled)",
		).Default(strconv.FormatBool(config.DefaultPGStatStatementsIncludeQuery)).Bool(),
		queryLength: kingpin.Flag(
			"collector.stat_statements.query_length",
			"Maximum length of the statement text.",
		).Default(strconv.FormatUint(uint64(config.DefaultPGStatStatementsQueryLength), 10)).Uint(),
		limit: kingpin.Flag(
			"collector.stat_statements.limit",
			"Maximum number of statements to return.",
		).Default(fmt.Sprintf("%d", config.DefaultPGStatStatementsLimit)).Uint(),
		excludeDatabases: kingpin.Flag(
			"collector.stat_statements.exclude_databases",
			"Comma-separated list of database names to exclude. (default: none)",
		).Default("").String(),
		excludeUsers: kingpin.Flag(
			"collector.stat_statements.exclude_users",
			"Comma-separated list of user names to exclude. (default: none)",
		).Default("").String(),
	}
}

func main() {
	kingpin.Version(version.Print("postgres_exporter"))
	kingpin.HelpFlag.Short('h')

	promslogConfig := &promslog.Config{}
	flag.AddFlags(kingpin.CommandLine, promslogConfig)
	if os.Getenv("DEBUG") == "1" {
		promslogConfig.Level.Set("debug")
	}
	kingpin.Parse()

	logger := promslog.New(promslogConfig)
	slog.SetDefault(logger)

	err := ini.MapTo(cfg, *configPath)
	if err != nil {
		slog.Error(fmt.Sprintf("Load config file %s failed: %s", *configPath, err.Error()))
		os.Exit(1)
	}

	// override flag value with config value
	// if it's not set
	overrideFlags()

	if *onlyDumpMaps {
		exporter.DumpMaps()
		return
	}

	registry := prometheus.NewRegistry()
	authHandler, err := config.NewHandler(registry)
	if err != nil {
		logger.Error("Failed to create config handler", "err", err)
		os.Exit(1)
	}

	if err := authHandler.ReloadAuthConfig(*configFile, logger); err != nil {
		// This is not fatal, but it means that auth must be provided for every dsn.
		logger.Warn("Error loading config", "err", err)
	}

	warnDeprecatedDataSourceEnvVars()

	dsns, err := getDataSources(dataSourceOpts{
		URI:      *datasourceURI,
		URIFile:  *datasourceURIFile,
		UserFile: *datasourceUserFile,
		PassFile: *datasourcePassFile,
	})
	if err != nil {
		logger.Error("Failed reading data sources", "err", err.Error())
		os.Exit(1)
	}

	cfg, err := buildConfig(dsns)
	if err != nil {
		logger.Error("Failed building config", "err", err)
		os.Exit(1)
	}
	logger.Info("Excluded databases", "databases", fmt.Sprintf("%v", cfg.ExcludeDatabases))

	if cfg.UserQueriesPath != "" {
		logger.Warn("The extended queries.yaml config is DEPRECATED", "file", cfg.UserQueriesPath)
	}

	if cfg.AutoDiscoverDatabases || *excludeDatabases != "" || *includeDatabases != "" {
		logger.Warn("Scraping additional databases via auto discovery is DEPRECATED")
	}

	if cfg.ConstantLabels != "" {
		logger.Warn("Constant labels on all metrics is DEPRECATED")
	}

	validatedConfig, err := cfg.Validate()
	if err != nil {
		logger.Error("Invalid config", "err", err)
		os.Exit(1)
	}

	pgRuntime, err := collector.NewRuntime(validatedConfig, logger)
	if err != nil {
		logger.Error("Failed to create runtime", "err", err)
		os.Exit(1)
	}
	defer func() {
		if err := pgRuntime.Close(); err != nil {
			logger.Error("Failed to close runtime", "err", err)
		}
	}()

	registry.MustRegister(
		prometheuscollectors.NewGoCollector(),
		prometheuscollectors.NewProcessCollector(prometheuscollectors.ProcessCollectorOpts{}),
		versioncollector.NewCollector(exporterName),
	)
	for _, collector := range pgRuntime.Collectors() {
		registry.MustRegister(collector)
	}

	http.Handle(*metricsPath, promhttp.HandlerFor(registry, promhttp.HandlerOpts{}))

	if *metricsPath != "/" && *metricsPath != "" {
		landingConfig := web.LandingConfig{
			Name:        "Postgres Exporter",
			Description: "Prometheus PostgreSQL server Exporter",
			Version:     version.Info(),
			Links: []web.LandingLinks{
				{
					Address: *metricsPath,
					Text:    "Metrics",
				},
			},
		}
		landingPage, err := web.NewLandingPage(landingConfig)
		if err != nil {
			logger.Error("error creating landing page", "err", err)
			os.Exit(1)
		}
		http.Handle("/", landingPage)
	}

	http.HandleFunc("/probe", handleProbe(logger, authHandler, cfg))
	http.HandleFunc("/-/reload", handleReload(authHandler, *configFile))

	reloadSignals := make(chan os.Signal, 1)
	signal.Notify(reloadSignals, syscall.SIGHUP)
	defer signal.Stop(reloadSignals)
	go handleReloadSignal(reloadSignals, authHandler, *configFile, logger)

	var authC authConfig
	if *webAuthFile != "" {
		authConfigBytes, err := os.ReadFile(*webAuthFile)
		if err != nil {
			slog.Error(err.Error())
			os.Exit(1)
		}
		if err := yaml.Unmarshal(authConfigBytes, &authC); err != nil {
			slog.Error(err.Error())
			os.Exit(1)
		}
	}

	tlsMinVer := (web.TLSVersion)(tls.VersionTLS12)
	tlsMaxVer := (web.TLSVersion)(tls.VersionTLS13)
	if tlsMinVersion != nil && *tlsMinVersion != "" {
		if err := yaml.Unmarshal([]byte(*tlsMinVersion), &tlsMinVer); err != nil {
			slog.Error(fmt.Sprintf("Unsupported tls minimum version: %s", *tlsMinVersion))
			os.Exit(1)
		}
	}
	if tlsMaxVersion != nil && *tlsMaxVersion != "" {
		if err := yaml.Unmarshal([]byte(*tlsMaxVersion), &tlsMaxVer); err != nil {
			slog.Error(fmt.Sprintf("Unsupported tls maximum version: %s", *tlsMaxVersion))
			os.Exit(1)
		}
	}

	cipherSuites := []web.Cipher{}
	if tlsCipherSuites != nil && len(*tlsCipherSuites) != 0 {
		allCipherSuites := append(tls.CipherSuites(), tls.InsecureCipherSuites()...)
		for _, tlsCipherSuite := range *tlsCipherSuites {
			var cipherSuite *tls.CipherSuite
			for _, v := range allCipherSuites {
				if v.Name == tlsCipherSuite {
					cipherSuite = v
					break
				}
			}
			if cipherSuite == nil {
				slog.Error(fmt.Sprintf("Unsupported cipher suite: %s", tlsCipherSuite))
				os.Exit(1)
			}
			cipherSuites = append(cipherSuites, web.Cipher(cipherSuite.ID))
		}
	}

	prometheusWebConfig := prometheusWebConfig{
		TLSConfig: prometheusTLSConfig{
			MinVersion:   &tlsMinVer,
			MaxVersion:   &tlsMaxVer,
			CipherSuites: cipherSuites,
		},
	}
	if authC.ServerUser != "" {
		hashedPsw, err := bcrypt.GenerateFromPassword([]byte(authC.ServerPassword), 0)
		if err != nil {
			slog.Error(err.Error())
			os.Exit(1)
		}
		prometheusWebConfig.Users = map[string]string{
			authC.ServerUser: string(hashedPsw),
		}
	}
	if *sslCertFile != "" || *sslKeyFile != "" {
		prometheusWebConfig.TLSConfig.TLSCertPath = *sslCertFile
		prometheusWebConfig.TLSConfig.TLSKeyPath = *sslKeyFile
	}

	if *webConfigFile == "" {
		slog.Error("Use web.config.file flag/config to tell the location of prometheus web file")
		os.Exit(1)
	}
	webConfigBytes, err := yaml.Marshal(prometheusWebConfig)
	if err != nil {
		slog.Error(err.Error())
		os.Exit(1)
	}
	if err = os.WriteFile(*webConfigFile, webConfigBytes, 0600); err != nil {
		slog.Error(err.Error())
		os.Exit(1)
	}

	srv := &http.Server{}
	toolkitFlags := &web.FlagConfig{
		WebSystemdSocket:   systemdSocket,
		WebListenAddresses: listenAddress,
		WebConfigFile:      webConfigFile,
	}
	if err := web.ListenAndServe(srv, toolkitFlags, logger); err != nil {
		slog.Error("Error running HTTP server", "err", err)
	}
}

type conf struct {
	DSN                   string       `ini:"dsn"`
	DisableDefaultMetrics bool         `ini:"disable-default-metrics"`
	Dumpmaps              bool         `ini:"dumpmaps"`
	Web                   webConfig    `ini:"web"`
	Extend                extendConfig `ini:"extend"`
}

type webConfig struct {
	ListenAddress string  `ini:"listen-address"`
	MetricsPath   string  `ini:"telemetry-path"`
	SSLCertFile   string  `ini:"ssl-cert-file"`
	SSLKeyFile    string  `ini:"ssl-key-file"`
	AuthFile      *string `ini:"auth-file"`
}

type extendConfig struct {
	QueryPath string `ini:"query-path"`
}

func configVisit(visitFn func(string, string, reflect.Value)) {
	type item struct {
		value   reflect.Value
		section string
	}

	items := []item{
		{
			value:   reflect.ValueOf(cfg).Elem(),
			section: "",
		},
	}
	for i := 0; i < len(items); i++ {
		for j := 0; j < items[i].value.Type().NumField(); j++ {
			fieldValue := items[i].value.Field(j)
			fieldType := items[i].value.Type().Field(j)
			section := items[i].section
			key := strings.SplitN(fieldType.Tag.Get("ini"), ",", 2)[0]

			if fieldValue.Kind() == reflect.Struct {
				if fieldValue.CanAddr() {
					if section == "" {
						section = key
					} else if section != key {
						section = fmt.Sprintf("%s.%s", section, key)
					}

					items = append(items, item{
						value:   fieldValue.Addr().Elem(),
						section: section,
					})
				}
				continue
			} else if fieldValue.Kind() == reflect.Ptr && fieldValue.Type().Elem().Kind() == reflect.String && fieldValue.IsNil() {
				continue
			}

			visitFn(section, key, fieldValue)
		}
	}
}

func overrideFlags() {
	configVisit(func(section, key string, fieldValue reflect.Value) {
		flagKey := fmt.Sprintf("%s.%s", section, key)
		if section == "" {
			flagKey = key
		}

		setByUser := setByUserMap[flagKey]
		kingpinF := kingpin.CommandLine.GetFlag(flagKey)
		if setByUser || kingpinF == nil {
			return
		}

		var values []reflect.Value
		if fieldValue.Kind() == reflect.Slice {
			for i := 0; i < fieldValue.Len(); i++ {
				values = append(values, fieldValue.Index(i))
			}
		} else {
			values = []reflect.Value{fieldValue}
		}

		for i := range values {
			switch values[i].Kind() {
			case reflect.Int, reflect.Int8, reflect.Int16, reflect.Float32, reflect.Int64:
				kingpinF.Model().Value.Set(strconv.FormatInt(values[i].Int(), 10))
			case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
				kingpinF.Model().Value.Set(strconv.FormatUint(values[i].Uint(), 10))
			case reflect.Bool:
				kingpinF.Model().Value.Set(strconv.FormatBool(values[i].Bool()))
			case reflect.Ptr:
				if !values[i].IsNil() {
					if values[i].Elem().Kind() == reflect.Bool {
						kingpinF.Model().Value.Set(strconv.FormatBool(values[i].Elem().Bool()))
					} else {
						kingpinF.Model().Value.Set(values[i].Elem().String())
					}
				}
			default:
				kingpinF.Model().Value.Set(values[i].String())
			}
		}
	})
}

type authConfig struct {
	ServerUser     string `yaml:"server_user,omitempty"`
	ServerPassword string `yaml:"server_password,omitempty"`
}

type prometheusWebConfig struct {
	TLSConfig prometheusTLSConfig `yaml:"tls_server_config"`
	Users     map[string]string   `yaml:"basic_auth_users"`
}

type prometheusTLSConfig struct {
	TLSCertPath  string          `yaml:"cert_file"`
	TLSKeyPath   string          `yaml:"key_file"`
	MinVersion   *web.TLSVersion `yaml:"min_version"`
	MaxVersion   *web.TLSVersion `yaml:"max_version"`
	CipherSuites []web.Cipher    `yaml:"cipher_suites,omitempty"`
}

// this function is for translating single-hyphen flags into long flags,
// to make it compatible with earily PMM/SSM version of node_exporter
func convertFlagAction(short rune) func(ctx *kingpin.ParseContext) error {
	convertedMap := make(map[rune]bool)

	return func(pc *kingpin.ParseContext) error {
		if convertedMap[short] {
			return nil
		}

		for _, elem := range pc.Elements {
			if elem.Clause == nil {
				continue
			}

			flagClause, ok := elem.Clause.(*kingpin.FlagClause)
			if !ok || flagClause.Model().Short != short {
				continue
			}

			ctx, err := kingpin.CommandLine.ParseContext([]string{fmt.Sprintf("--%c%s", short, *elem.Value)})
			if err != nil && ctx != nil && len(ctx.Elements) > 0 && ctx.Elements[0].Clause != nil {
				// with standard flag package, single-hyphen bool flag is in format
				// '-<name>=<bool>', this code block here tries to translate it into
				// kingpin long bool flag

				clause, ok := ctx.Elements[0].Clause.(*kingpin.FlagClause)
				if !ok || !clause.Model().IsBoolFlag() {
					return err
				}

				boolStrs := strings.Split(*elem.Value, "=")
				if len(boolStrs) == 1 {
					return err
				}

				var boolValue bool
				boolValue, err = strconv.ParseBool(boolStrs[len(boolStrs)-1])
				if err != nil {
					return err
				}

				if boolValue {
					ctx, err = kingpin.CommandLine.ParseContext([]string{fmt.Sprintf("--%s", clause.Model().Name)})
				} else {
					ctx, err = kingpin.CommandLine.ParseContext([]string{fmt.Sprintf("--no-%s", clause.Model().Name)})
				}
			}
			if err != nil || ctx == nil || len(ctx.Elements) == 0 || ctx.Elements[0].Clause == nil {
				return err
			}

			flag, ok := ctx.Elements[0].Clause.(*kingpin.FlagClause)
			if !ok {
				return fmt.Errorf("unknow flag")
			}

			setByUserMap[flag.Model().Name] = true
			if err = flag.Model().Value.Set(*ctx.Elements[0].Value); err != nil {
				return err
			}
		}

		convertedMap[short] = true
		return nil
	}
}

func buildConfig(dsns []string) (config.Config, error) {
	parsedCollectionTimeout, err := parseCollectionTimeout(*collectionTimeout)
	if err != nil {
		return config.Config{}, err
	}

	cfg := config.NewConfigWithDefaults()
	cfg.DataSourceNames = dsns
	cfg.MetricPrefix = *metricPrefix
	cfg.CollectionTimeout = parsedCollectionTimeout
	cfg.WrapLargeCounters = *wrapLargeCounters
	cfg.DisableDefaultMetrics = *disableDefaultMetrics
	cfg.AutoDiscoverDatabases = *autoDiscoverDatabases
	cfg.AutoDiscoverDatabasesMaxConcurrency = *autoDiscoverDatabasesMaxConcurrency
	cfg.UserQueriesPath = *queriesPath
	cfg.ConstantLabels = *constantLabelsList
	cfg.ExcludeDatabases = splitList(*excludeDatabases)
	cfg.IncludeDatabases = splitList(*includeDatabases)
	cfg.Collectors = collectorFlags.states()
	cfg.LongRunningTransactions = config.LongRunningTransactionsConfig{
		Threshold: *longRunningTransactionsThreshold,
	}
	cfg.PGStatStatements = config.PGStatStatementsConfig{
		IncludeQuery:     *statStatementsFlags.includeQuery,
		QueryLength:      *statStatementsFlags.queryLength,
		Limit:            *statStatementsFlags.limit,
		ExcludeDatabases: splitList(*statStatementsFlags.excludeDatabases),
		ExcludeUsers:     splitList(*statStatementsFlags.excludeUsers),
	}
	return cfg, nil
}

func (flags collectorFlagSet) states() map[string]bool {
	states := make(map[string]bool, len(flags))
	for name, value := range flags {
		states[name] = *value
	}
	return states
}

func splitList(value string) []string {
	if strings.TrimSpace(value) == "" {
		return nil
	}
	values := strings.Split(value, ",")
	result := make([]string, 0, len(values))
	for _, value := range values {
		if trimmed := strings.TrimSpace(value); trimmed != "" {
			result = append(result, trimmed)
		}
	}
	return result
}

func parseCollectionTimeout(value string) (time.Duration, error) {
	duration, err := time.ParseDuration(value)
	if err != nil {
		return 0, fmt.Errorf("invalid collection timeout %q: %w", value, err)
	}
	return duration, nil
}
