package config

// v07AppFile is the deployment app.json contract. The old delay_queue key
// is deliberately absent, so strict decode rejects it.
type v07AppFile struct {
	Name         string       `json:"app_name"`
	Description  string       `json:"description"`
	Version      string       `json:"version"`
	Scheduler    v07Scheduler `json:"scheduler"`
	Functions    []function   `json:"functions"`
	Dependencies []dependency `json:"dependencies"`
	Triggers     []trigger    `json:"triggers"`
}

type v07Scheduler struct {
	Domain Domain `json:"resource_probe"`
}

// ParseV07 parses deployment app.json without the former Delay Queue.
// Parse and the temporary shared Delay field are removed in DEV-09 together
// with the old local router and its legacy regression fixtures.
func ParseV07(data []byte) (*App, error) {
	var raw v07AppFile
	if err := decode(data, &raw); err != nil {
		return nil, err
	}
	return buildApp(fileConfig{
		Name: raw.Name, Description: raw.Description, Version: raw.Version,
		Scheduler: scheduler{Domain: raw.Scheduler.Domain},
		Functions: raw.Functions, Dependencies: raw.Dependencies, Triggers: raw.Triggers,
	}, Delay{})
}
