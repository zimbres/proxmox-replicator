package replica

import (
	"encoding/json"
	"fmt"
	"maps"
	"net"
	"regexp"
	"strings"
)

var recoveryNIC = regexp.MustCompile(`^net([0-9]|[1-9][0-9])$`)

func recoveryNICProperties(value string) (map[string]string, error) {
	if value == "" || len(value) > 1024 || strings.ContainsAny(value, "\r\n\x00") {
		return nil, fmt.Errorf("invalid NIC configuration")
	}
	properties := make(map[string]string)
	for _, item := range strings.Split(value, ",") {
		key, val, ok := strings.Cut(item, "=")
		if !ok || key == "" || val == "" || properties[key] != "" {
			return nil, fmt.Errorf("invalid NIC property")
		}
		properties[key] = val
	}
	for model, value := range properties {
		if mac, err := net.ParseMAC(value); model != "macaddr" && err == nil && len(mac) == 6 {
			if properties["model"] != "" || properties["macaddr"] != "" {
				return nil, fmt.Errorf("ambiguous NIC model or MAC address")
			}
			properties["model"], properties["macaddr"] = model, value
			delete(properties, model)
		}
	}
	mac, err := net.ParseMAC(properties["macaddr"])
	if err != nil || len(mac) != 6 || properties["model"] == "" {
		return nil, fmt.Errorf("NIC must specify its model and a 48-bit MAC address")
	}
	properties["macaddr"] = mac.String()
	return properties, nil
}

// RecoveryNetwork extracts the full settings of each source NIC, including its MAC.
func RecoveryNetwork(config map[string]json.RawMessage) (map[string]string, error) {
	network := make(map[string]string)
	for key, raw := range config {
		if !recoveryNIC.MatchString(key) {
			continue
		}
		value := rawString(raw)
		if _, err := recoveryNICProperties(value); err != nil {
			return nil, fmt.Errorf("%s: %w", key, err)
		}
		network[key] = value
	}
	return network, nil
}

func verifyRecoveryNetwork(config map[string]json.RawMessage, expected map[string]string) error {
	actual, err := RecoveryNetwork(config)
	if err != nil {
		return err
	}
	if len(actual) != len(expected) {
		return fmt.Errorf("destination NIC count does not match the requested configuration")
	}
	for key, value := range expected {
		want, err := recoveryNICProperties(value)
		if err != nil {
			return fmt.Errorf("%s: %w", key, err)
		}
		got, err := recoveryNICProperties(actual[key])
		if err != nil || !maps.Equal(got, want) {
			return fmt.Errorf("destination %s does not match the source NIC configuration", key)
		}
	}
	return nil
}
