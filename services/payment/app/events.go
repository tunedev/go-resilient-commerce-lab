package app

// Event types recorded against a payment's aggregate, shared by Charge and
// the Reconciler: both settle a payment to succeeded, failed or unknown, and
// the Reconciler alone escalates one to manual_review.
const (
	eventPaymentSucceeded    = "PaymentSucceeded"
	eventPaymentFailed       = "PaymentFailed"
	eventPaymentUnknown      = "PaymentUnknown"
	eventPaymentManualReview = "PaymentManualReviewRequired"
)
