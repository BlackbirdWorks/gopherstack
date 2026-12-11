package dax

// Settings holds DAX data-plane configuration. Kong embeds it in the root CLI.
type Settings struct {
	ListenAddr    string `json:"listen_addr"    env:"DAX_LISTEN_ADDR"    default:":8111" help:"Listen address of the DAX data-plane (binary protocol) listener."`                                                                                                             //nolint:lll // Kong struct tag makes this line long
	AdvertiseHost string `json:"advertise_host" env:"DAX_ADVERTISE_HOST" default:""      help:"Host the DAX data plane advertises to clients (Endpoints call, ClusterDiscoveryEndpoint, node endpoints); an IP, or a name the server can resolve. Empty = listener address."` //nolint:lll // Kong struct tag makes this line long
	AdvertisePort int    `json:"advertise_port" env:"DAX_ADVERTISE_PORT" default:"0"     help:"Port the DAX data plane advertises to clients, e.g. the published container port. 0 = listener port."`                                                                         //nolint:lll // Kong struct tag makes this line long
}

// ConfigProvider extracts DAX settings from the abstract AppContext Config.
type ConfigProvider interface {
	GetDAXSettings() Settings
}
