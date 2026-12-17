package markers

import "testing"

func TestDatabaseName(t *testing.T) {
	cases := map[string]string{
		"":         "Kerberos",
		"   ":      "Kerberos",
		"HubQA":    "HubQA",
		" HubQA\n": "HubQA",
	}
	for configured, want := range cases {
		if got := databaseName(configured); got != want {
			t.Errorf("databaseName(%q) = %q, want %q", configured, got, want)
		}
	}
}
