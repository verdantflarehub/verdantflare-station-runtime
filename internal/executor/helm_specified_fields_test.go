package executor

import "testing"

func specContainer(env []interface{}, mounts []interface{}) map[string]interface{} {
	return map[string]interface{}{
		"template": map[string]interface{}{
			"spec": map[string]interface{}{
				"containers": []interface{}{map[string]interface{}{
					"name":         "control",
					"env":          env,
					"volumeMounts": mounts,
				}},
			},
		},
	}
}

func aceStepMounts(checkpoints, output string) []interface{} {
	return []interface{}{
		map[string]interface{}{"name": "data", "mountPath": checkpoints, "subPath": "checkpoints"},
		map[string]interface{}{"name": "data", "mountPath": output, "subPath": "output"},
	}
}

func TestSpecifiedFieldsEqualTreatsOmittedEmptyEnvValueAsEqual(t *testing.T) {
	want := specContainer([]interface{}{
		map[string]interface{}{"name": "MUSIC3_CHENGDU_BRIDGE_URL", "value": ""},
		map[string]interface{}{"name": "FOO", "value": "bar"},
	}, nil)
	live := specContainer([]interface{}{
		map[string]interface{}{"name": "MUSIC3_CHENGDU_BRIDGE_URL"},
		map[string]interface{}{"name": "FOO", "value": "bar"},
	}, nil)
	if !specifiedFieldsEqual(want, live) {
		t.Fatal("empty env value omitted by the API server must not be drift")
	}
	if !specifiedFieldsEqual(map[string]interface{}{"value": ""}, map[string]interface{}{"value": nil}) {
		t.Fatal("explicit nil live value must match empty string")
	}
}

func TestSpecifiedFieldsEqualDetectsChangedEnvValue(t *testing.T) {
	want := specContainer([]interface{}{map[string]interface{}{"name": "FOO", "value": "bar"}}, nil)
	for name, env := range map[string]interface{}{
		"changed": map[string]interface{}{"name": "FOO", "value": "tampered"},
		"removed": map[string]interface{}{"name": "FOO"},
		"emptied": map[string]interface{}{"name": "FOO", "value": ""},
	} {
		if specifiedFieldsEqual(want, specContainer([]interface{}{env}, nil)) {
			t.Fatalf("%s env value must be drift", name)
		}
	}
	emptyWant := specContainer([]interface{}{map[string]interface{}{"name": "FOO", "value": ""}}, nil)
	if specifiedFieldsEqual(emptyWant, specContainer([]interface{}{map[string]interface{}{"name": "FOO", "value": "set"}}, nil)) {
		t.Fatal("non-empty live value replacing empty want must be drift")
	}
}

func TestSpecifiedFieldsEqualMatchesSharedVolumeMountsByMountPath(t *testing.T) {
	want := specContainer(nil, aceStepMounts("/app/checkpoints", "/app/output"))
	live := specContainer(nil, aceStepMounts("/app/checkpoints", "/app/output"))
	if !specifiedFieldsEqual(want, live) {
		t.Fatal("two mounts of the same volume must pair by mountPath")
	}
	reordered := specContainer(nil, []interface{}{
		map[string]interface{}{"name": "data", "mountPath": "/app/output", "subPath": "output"},
		map[string]interface{}{"name": "data", "mountPath": "/app/checkpoints", "subPath": "checkpoints"},
	})
	if !specifiedFieldsEqual(want, reordered) {
		t.Fatal("live mount order must not matter")
	}
}

func TestSpecifiedFieldsEqualDetectsVolumeMountTampering(t *testing.T) {
	want := specContainer(nil, aceStepMounts("/app/checkpoints", "/app/output"))
	if specifiedFieldsEqual(want, specContainer(nil, aceStepMounts("/app/checkpoints", "/app/tampered"))) {
		t.Fatal("changed mountPath must be drift")
	}
	swappedSubPath := specContainer(nil, []interface{}{
		map[string]interface{}{"name": "data", "mountPath": "/app/checkpoints", "subPath": "output"},
		map[string]interface{}{"name": "data", "mountPath": "/app/output", "subPath": "checkpoints"},
	})
	if specifiedFieldsEqual(want, swappedSubPath) {
		t.Fatal("changed subPath must be drift")
	}
	renamed := specContainer(nil, []interface{}{
		map[string]interface{}{"name": "data", "mountPath": "/app/checkpoints", "subPath": "checkpoints"},
		map[string]interface{}{"name": "other", "mountPath": "/app/output", "subPath": "output"},
	})
	if specifiedFieldsEqual(want, renamed) {
		t.Fatal("changed volume name must be drift")
	}
}

func TestSpecifiedFieldsEqualMatchesPortsByContainerPortAndProtocol(t *testing.T) {
	want := []interface{}{
		map[string]interface{}{"containerPort": int64(8080), "protocol": "UDP"},
		map[string]interface{}{"containerPort": int64(8080), "protocol": "TCP"},
	}
	live := []interface{}{
		map[string]interface{}{"containerPort": int64(8080), "protocol": "TCP"},
		map[string]interface{}{"containerPort": int64(8080), "protocol": "UDP"},
	}
	if !specifiedFieldsEqual(want, live) {
		t.Fatal("ports must pair by (containerPort, protocol)")
	}
	if specifiedFieldsEqual(want, []interface{}{
		map[string]interface{}{"containerPort": int64(9090), "protocol": "TCP"},
		map[string]interface{}{"containerPort": int64(8080), "protocol": "UDP"},
	}) {
		t.Fatal("changed containerPort must be drift")
	}
}
