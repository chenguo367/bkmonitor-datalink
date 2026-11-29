// Tencent is pleased to support the open source community by making
// 蓝鲸智云 - 监控平台 (BlueKing - Monitor) available.
// Copyright (C) 2017-2026 Tencent. All rights reserved.
// Licensed under the MIT License (the "License"); you may not use this file except in compliance with the License.
// You may obtain a copy of the License at http://opensource.org/licenses/MIT
// Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on
// an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the
// specific language governing permissions and limitations under the License.

package execution_test

import (
	"encoding/json"
	"testing"

	"github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/contract"
	"github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/execution"
)

// A series' identity is its group's identity fields in name order, one it
// lacks bound to null - added to its dimensions and counted - and a
// dimension that is no identity field left out; where the group's
// dimensions are dynamic, every dimension it has. Its digest is the
// canonical identity digest of those fields.
func TestASeriesIdentityIsItsGroupsIdentityFieldsInNameOrder(t *testing.T) {
	facts := execution.QueryPlanFacts{TenantID: "tenant", BusinessID: "2"}
	facts.Normalization.DatasetContract.IdentityFields = []string{"ip", "device", "cloud"}
	dimensions := map[string]json.RawMessage{"ip": json.RawMessage(`"192.0.2.1"`), "device": json.RawMessage(`"eth0"`),
		"other": json.RawMessage(`"x"`)}
	identity, err := execution.DeriveSeriesIdentity(facts, dimensions)
	if err != nil {
		t.Fatal(err)
	}
	want := []contract.DimensionFieldV2{{Name: "cloud", Value: execution.NullDimension},
		{Name: "device", Value: json.RawMessage(`"eth0"`)}, {Name: "ip", Value: json.RawMessage(`"192.0.2.1"`)}}
	if len(identity.Fields) != len(want) || identity.NullFields != 1 || string(dimensions["cloud"]) != "null" {
		t.Fatalf("identity %+v, dimensions %v", identity, dimensions)
	}
	for index := range want {
		if identity.Fields[index].Name != want[index].Name || string(identity.Fields[index].Value) != string(want[index].Value) {
			t.Fatalf("field %d: %+v, want %+v", index, identity.Fields[index], want[index])
		}
	}
	digest, err := contract.DeriveDimensionIdentityDigestV2("tenant", "2", want)
	if err != nil || identity.Encoding.Digest != digest {
		t.Fatalf("identity digest %s, want %s (%v)", identity.Encoding.Digest, digest, err)
	}
	facts.Normalization.DatasetContract.DynamicDimensions = true
	dynamic, err := execution.DeriveSeriesIdentity(facts, map[string]json.RawMessage{"z": json.RawMessage(`"1"`), "a": json.RawMessage(`"2"`)})
	if err != nil || len(dynamic.Fields) != 2 || dynamic.Fields[0].Name != "a" || dynamic.Fields[1].Name != "z" || dynamic.NullFields != 0 {
		t.Fatalf("dynamic identity %+v (%v), want a and z, nothing null", dynamic, err)
	}
}
