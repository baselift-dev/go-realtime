package tenant

import "time"

type Extension struct {
	ID               string         `json:"-"`
	Type             string         `json:"type"`
	Settings         map[string]any `json:"settings"`
	TenantExternalID string         `json:"-"`
	InsertedAt       time.Time      `json:"inserted_at,omitempty"`
	UpdatedAt        time.Time      `json:"updated_at,omitempty"`
}

type Tenant struct {
	ID                               string         `json:"id"`
	Name                             string         `json:"name"`
	ExternalID                       string         `json:"external_id"`
	JWTSecret                        *string        `json:"-"`
	JWTJWKS                          map[string]any `json:"-"`
	PostgresCDCDefault               string         `json:"-"`
	MaxConcurrentUsers               int            `json:"max_concurrent_users"`
	MaxEventsPerSecond               int            `json:"max_events_per_second"`
	MaxPresenceEventsPerSecond       int            `json:"-"`
	MaxPayloadSizeInKB               int            `json:"-"`
	MaxBytesPerSecond                int            `json:"-"`
	MaxChannelsPerClient             int            `json:"max_channels_per_client"`
	MaxJoinsPerSecond                int            `json:"max_joins_per_second"`
	Suspend                          bool           `json:"-"`
	PrivateOnly                      bool           `json:"private_only"`
	MigrationsRan                    int            `json:"-"`
	BroadcastAdapter                 string         `json:"-"`
	MaxClientPresenceEventsPerWindow *int           `json:"max_client_presence_events_per_window"`
	ClientPresenceWindowMS           *int           `json:"client_presence_window_ms"`
	PresenceEnabled                  bool           `json:"presence_enabled"`
	FeatureFlags                     map[string]any `json:"-"`
	Extensions                       []Extension    `json:"extensions"`
	InsertedAt                       time.Time      `json:"inserted_at"`
	UpdatedAt                        time.Time      `json:"-"`
}

type Upsert struct {
	Name                             *string        `json:"name"`
	ExternalID                       string         `json:"external_id"`
	JWTSecret                        *string        `json:"jwt_secret"`
	JWTJWKS                          map[string]any `json:"jwt_jwks"`
	PostgresCDCDefault               *string        `json:"postgres_cdc_default"`
	MaxConcurrentUsers               *int           `json:"max_concurrent_users"`
	MaxEventsPerSecond               *int           `json:"max_events_per_second"`
	MaxPresenceEventsPerSecond       *int           `json:"max_presence_events_per_second"`
	MaxPayloadSizeInKB               *int           `json:"max_payload_size_in_kb"`
	MaxBytesPerSecond                *int           `json:"max_bytes_per_second"`
	MaxChannelsPerClient             *int           `json:"max_channels_per_client"`
	MaxJoinsPerSecond                *int           `json:"max_joins_per_second"`
	Suspend                          *bool          `json:"suspend"`
	PrivateOnly                      *bool          `json:"private_only"`
	BroadcastAdapter                 *string        `json:"broadcast_adapter"`
	MaxClientPresenceEventsPerWindow *int           `json:"max_client_presence_events_per_window"`
	ClientPresenceWindowMS           *int           `json:"client_presence_window_ms"`
	PresenceEnabled                  *bool          `json:"presence_enabled"`
	FeatureFlags                     map[string]any `json:"feature_flags"`
	Extensions                       *[]Extension   `json:"extensions"`
}

func (t Tenant) Public() Tenant {
	t.JWTSecret = nil
	t.JWTJWKS = nil
	for i := range t.Extensions {
		settings := make(map[string]any, len(t.Extensions[i].Settings))
		for k, v := range t.Extensions[i].Settings {
			if k != "db_password" {
				settings[k] = v
			}
		}
		t.Extensions[i].Settings = settings
	}
	return t
}

func (t Tenant) PostgresSettings() (map[string]any, bool) {
	for _, ext := range t.Extensions {
		if ext.Type == "postgres_cdc_rls" || ext.Type == "postgres" {
			return ext.Settings, true
		}
	}
	return nil, false
}
