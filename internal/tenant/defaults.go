package tenant

import "github.com/supabase-community/go-realtime/internal/config"

func ApplyDefaults(in Upsert, c config.Config) Upsert {
	if in.Name == nil {
		v := in.ExternalID
		in.Name = &v
	}
	defaultInt(&in.MaxConcurrentUsers, c.DefaultMaxUsers)
	defaultInt(&in.MaxEventsPerSecond, c.DefaultMaxEventsPerSec)
	defaultInt(&in.MaxPresenceEventsPerSecond, c.DefaultMaxPresencePerSec)
	defaultInt(&in.MaxPayloadSizeInKB, c.DefaultMaxPayloadKB)
	defaultInt(&in.MaxBytesPerSecond, c.DefaultMaxBytesPerSec)
	defaultInt(&in.MaxChannelsPerClient, c.DefaultMaxChannels)
	defaultInt(&in.MaxJoinsPerSecond, c.DefaultMaxJoinsPerSec)
	defaultInt(&in.MaxClientPresenceEventsPerWindow, c.DefaultPresenceCalls)
	defaultInt(&in.ClientPresenceWindowMS, c.DefaultPresenceWindowMS)
	if in.PostgresCDCDefault == nil {
		v := "postgres_cdc_rls"
		in.PostgresCDCDefault = &v
	}
	if in.BroadcastAdapter == nil {
		v := "gen_rpc"
		in.BroadcastAdapter = &v
	}
	return in
}

func defaultInt(target **int, v int) {
	if *target == nil {
		*target = &v
	}
}
