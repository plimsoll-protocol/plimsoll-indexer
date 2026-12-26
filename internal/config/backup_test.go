package config

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestBackupAndPushgatewayDefaults(t *testing.T) {
	setBase(t)
	c, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	want := Backup{Region: "us-east-1", Interval: 24 * time.Hour, Keep: 7}
	if c.Backup != want || c.Backup.Enabled() || c.Pushgateway != (Pushgateway{}) {
		t.Errorf("backup %+v, pushgateway %+v", c.Backup, c.Pushgateway)
	}
}

func TestBackupAndPushgatewayValues(t *testing.T) {
	setBase(t)
	for k, v := range map[string]string{
		"BACKUP_S3_BUCKET": "b", "BACKUP_S3_ENDPOINT": "https://s3.example.com/", "BACKUP_S3_REGION": "auto",
		"BACKUP_S3_PREFIX": "p/", "BACKUP_S3_PATH_STYLE": "true", "BACKUP_S3_ACCESS_KEY_ID": "id",
		"BACKUP_S3_SECRET_ACCESS_KEY": "s3-hunter2", "BACKUP_INTERVAL": "6h", "BACKUP_KEEP": "0",
		"PUSHGATEWAY_URL": "http://push.example:9091/", "PUSHGATEWAY_USERNAME": "u", "PUSHGATEWAY_PASSWORD": "push-hunter2",
	} {
		t.Setenv(k, v)
	}
	c, report := Validate()
	if err := report.Err(); err != nil {
		t.Fatal(err)
	}
	want := Backup{Bucket: "b", Endpoint: "https://s3.example.com", Region: "auto", Prefix: "p/", PathStyle: true,
		AccessKeyID: "id", SecretAccessKey: "s3-hunter2", Interval: 6 * time.Hour}
	if c.Backup != want || c.Pushgateway != (Pushgateway{URL: "http://push.example:9091", Username: "u", Password: "push-hunter2"}) {
		t.Errorf("backup %+v, pushgateway %+v", c.Backup, c.Pushgateway)
	}
	if out := fmt.Sprintf("%+v %#v %s", c, c, report.Table()); strings.Contains(out, "hunter2") {
		t.Errorf("a secret was printed: %s", out)
	}
}

func TestBackupAndPushgatewayRejectBadValues(t *testing.T) {
	for _, tc := range []struct{ name, value, want string }{
		{"BACKUP_S3_ENDPOINT", "s3.example.com", "BACKUP_S3_ENDPOINT"},
		{"BACKUP_S3_PATH_STYLE", "maybe", "BACKUP_S3_PATH_STYLE"},
		{"BACKUP_S3_ACCESS_KEY_ID", "id", "must be configured together"},
		{"BACKUP_S3_SECRET_ACCESS_KEY", "hunter2", "must be configured together"},
		{"BACKUP_INTERVAL", "0", "BACKUP_INTERVAL"},
		{"BACKUP_KEEP", "-1", "BACKUP_KEEP"},
		{"PUSHGATEWAY_URL", "gateway:9091", "PUSHGATEWAY_URL"},
		{"PUSHGATEWAY_URL", "http://u:hunter2@gateway", "must not contain credentials"},
		{"PUSHGATEWAY_URL", "http://u:hunter2@gate way", "PUSHGATEWAY_URL"},
	} {
		t.Run(tc.name+"="+tc.value, func(t *testing.T) {
			setBase(t)
			t.Setenv(tc.name, tc.value)
			_, report := Validate()
			err := report.Err()
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %v, want %q", err, tc.want)
			}
			if strings.Contains(err.Error()+report.Table(), "hunter2") {
				t.Errorf("a secret was printed:\n%v\n%s", err, report.Table())
			}
		})
	}
}
