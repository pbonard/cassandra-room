package db

import (
	"slices"
	"testing"
	"time"

	"github.com/datastax/go-cassandra-native-protocol/message"
	"github.com/stretchr/testify/require"
)

// TestCMSReconfigurationRecorded checks that the target of a
// reconfiguration of the metadata service is part of the metadata: a
// reconfiguration interrupted after its first step is finished by another
// node, a different one is refused meanwhile, and one can be cancelled,
// leaving the members of its last step.
func TestCMSReconfigurationRecorded(t *testing.T) {
	c := newTestCluster(t, 4)
	initial := slices.Clone(c.nodes[0].proxy.cmsMembers())
	want := slices.Sorted(slices.Values([]string{c.addrs[0], c.addrs[1], c.addrs[2]}))

	// Node 1 records the target and takes one step, then stops (as if it
	// crashed): the target stays recorded everywhere.
	_, err := c.nodes[1].change("PREPARE_CMS_RECONFIGURATION", func(n *Schema) (message.Message, bool, error) {
		n.CMSTarget = want
		return nil, true, nil
	})
	require.NoError(t, err)
	for i := range c.nodes {
		require.Eventually(t, func() bool { return slices.Equal(c.nodes[i].schema.Load().CMSTarget, want) }, 5*time.Second, 10*time.Millisecond)
	}
	require.Equal(t, want, c.nodes[3].CMSState().Target)

	// Another reconfiguration is refused while it is in progress; asking
	// for the same target resumes it.
	require.ErrorContains(t, c.nodes[2].ReconfigureCMS([]string{c.addrs[0], c.addrs[3]}), "in progress")

	// Node 3, not a member, finishes it.
	require.NoError(t, c.nodes[3].ResumeCMSReconfiguration())
	s := c.nodes[3].schema.Load()
	require.Empty(t, s.CMSTarget)
	got := slices.Sorted(slices.Values(s.CMS))
	require.Equal(t, want, got)
	require.NotEqual(t, initial, got)
	require.NoError(t, c.nodes[0].ResumeCMSReconfiguration(), "nothing in progress")

	// A reconfiguration cancelled after its target was recorded keeps the
	// members of its last step.
	_, err = c.nodes[0].change("PREPARE_CMS_RECONFIGURATION", func(n *Schema) (message.Message, bool, error) {
		n.CMSTarget = []string{c.addrs[0]}
		return nil, true, nil
	})
	require.NoError(t, err)
	require.NoError(t, c.nodes[2].CancelCMSReconfiguration())
	s = c.nodes[2].schema.Load()
	require.Empty(t, s.CMSTarget)
	require.Equal(t, want, slices.Sorted(slices.Values(s.CMS)))
	kinds := map[string]bool{}
	for _, e := range s.Log {
		kinds[e.Kind] = true
	}
	require.True(t, kinds["CANCEL_CMS_RECONFIGURATION"])

	// A new one runs to its end, and clears its target with its last step.
	require.NoError(t, c.nodes[2].ReconfigureCMS([]string{c.addrs[1], c.addrs[2], c.addrs[3]}))
	s = c.nodes[2].schema.Load()
	require.Empty(t, s.CMSTarget)
	require.Equal(t, slices.Sorted(slices.Values([]string{c.addrs[1], c.addrs[2], c.addrs[3]})), slices.Sorted(slices.Values(s.CMS)))
	c.ok(3, quorum, "CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}")
}
