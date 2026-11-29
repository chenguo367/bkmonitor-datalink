// Tencent is pleased to support the open source community by making
// 蓝鲸智云 - 监控平台 (BlueKing - Monitor) available.
// Copyright (C) 2017-2026 Tencent. All rights reserved.
// Licensed under the MIT License (the "License"); you may not use this file except in compliance with the License.
// You may obtain a copy of the License at http://opensource.org/licenses/MIT
// Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on
// an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the
// specific language governing permissions and limitations under the License.

package inputslice

import (
	"slices"
	"strings"
)

// ValuesCut is the Cut a Query Group's tree starts in from the values its
// dimensions hold as the provider listed them (015 C2 section 4.9, (d)),
// each dimension's list complete or cutShort: the provider stops each at its
// limit on its own, so one cut short says nothing of the others. In the order
// given, a dimension listed whole with one value or none tells nothing apart
// and is passed over - a host metric's cloud id, one value throughout, before
// its hosts. The first that is not decides: listed whole with two values or
// more, it is cut at their longest common literal prefix, each alphabet
// character that follows it in some value kept apart; cut short, it is cut
// at its root by the fixed alphabet (FixedCut), its values unknown but the
// dimensions before it passed over. Whatever the values do not show is in
// the split's rest - another character after the prefix, a value that ends
// where it does, a value the list left out, a series without the label - so
// the cut is a partition of any Query Group, the one listed or not: the
// values give it its shape, never its completeness, which the slices read
// whole prove. False when no dimension tells two values apart.
//
// Only the alphabet's characters are kept apart, as a split by prefix keeps
// them (PrefixSplitChildren): an upper-case letter after the prefix is in the
// rest with any other character. A dimension whose values differ only past a
// character no prefix may hold is passed over too.
func ValuesCut(dimensions []string, values map[string][]string, cutShort map[string]bool) (Cut, bool) {
	for index, dimension := range dimensions {
		if cutShort[dimension] {
			return FixedCut(dimension), true
		}
		held := slices.Clone(values[dimension])
		slices.Sort(held)
		held = slices.Compact(held)
		if len(held) < 2 {
			continue
		}
		at := commonLiteralPrefix(held[0], held[len(held)-1])
		var apart strings.Builder
		for position := 0; position < len(alphabet); position++ {
			character := alphabet[position]
			if slices.ContainsFunc(held, func(value string) bool { return len(value) > len(at) && value[len(at)] == character }) {
				apart.WriteByte(character)
			}
		}
		root := segment{dimension: index, byPrefix: true}
		if apart.Len() == 0 || !root.canSplitAt(at, apart.String()) {
			continue
		}
		return Cut{Dimension: dimension, byPrefix: true, at: at, apart: apart.String()}, true
	}
	return Cut{}, false
}

// commonLiteralPrefix is the longest prefix low and high share - the least
// and the greatest of a sorted list, whose prefix every value between them
// shares - up to its first character no prefix may hold (literal).
func commonLiteralPrefix(low, high string) string {
	end := 0
	for end < len(low) && end < len(high) && low[end] == high[end] && strings.IndexByte(literal, low[end]) >= 0 {
		end++
	}
	return low[:end]
}
