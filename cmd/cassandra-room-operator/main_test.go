package main

import (
	"testing"

	corev1 "k8s.io/api/core/v1"

	v1 "github.com/pbonard/cassandra-room/operator/api/v1alpha1"
)

// TestCacheOptions: watching one namespace still reads the ClientConfigs
// (and their secrets) of another.
func TestCacheOptions(t *testing.T) {
	if o := cacheOptions("", "system", true); o.DefaultNamespaces != nil || o.ByObject != nil {
		t.Fatalf("all namespaces: %+v", o)
	}
	o := cacheOptions("apps", "system", true)
	if _, ok := o.DefaultNamespaces["apps"]; !ok || len(o.DefaultNamespaces) != 1 {
		t.Fatalf("default namespaces: %v", o.DefaultNamespaces)
	}
	found := 0
	for obj, b := range o.ByObject {
		switch obj.(type) {
		case *v1.ClientConfig, *corev1.Secret:
			found++
			if _, ok := b.Namespaces["system"]; !ok {
				t.Errorf("%T: %v", obj, b.Namespaces)
			}
			if _, ok := b.Namespaces["apps"]; !ok {
				t.Errorf("%T: %v", obj, b.Namespaces)
			}
		}
	}
	if found != 2 {
		t.Fatalf("by object: %v", o.ByObject)
	}
	if o := cacheOptions("apps", "system", false); o.ByObject != nil {
		t.Fatalf("data plane only: %v", o.ByObject)
	}
	if o := cacheOptions("apps", "apps", true); o.ByObject != nil {
		t.Fatalf("same namespace: %v", o.ByObject)
	}
}
