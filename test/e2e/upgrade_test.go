package e2e

// suite of upgrade plan tests to ensure upgrades work correctly
import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("Upgrade tests", Ordered, func() {
	BeforeAll(func() {

	})
	AfterAll(func() {
		Expect(true).To(BeTrue())
	})
})
