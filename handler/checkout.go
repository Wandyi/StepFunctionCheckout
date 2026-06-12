package handler

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/aws/aws-lambda-go/events"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/sfn"
	"github.com/google/uuid"
)

type CheckoutRequest struct {
	UserID     string `json:"user_id"`
	CartID     string `json:"cart_id"`
	CouponCode string `json:"coupon_code,omitempty"`
}

type CheckoutResponse struct {
	CheckoutID string `json:"checkout_id"`
	Status     string `json:"status"`
}

type Handler struct {
	ddb        *dynamodb.Client
	sfnClient  *sfn.Client
	sfnArn     string
	idempTable string
}

func (h *Handler) HandleCheckout(ctx context.Context, req events.APIGatewayProxyRequest) (events.APIGatewayProxyResponse, error) {
	var body CheckoutRequest
	if err := json.Unmarshal([]byte(req.Body), &body); err != nil {
		return clientError(http.StatusBadRequest, "invalid request body")
	}
	if body.UserID == "" || body.CartID == "" {
		return clientError(http.StatusBadRequest, "user_id and cart_id required")
	}

	checkoutID := uuid.New().String()

	// ── Idempotency gate: conditional put on (user_id, cart_id) ──────────────
	// Prevents two concurrent requests for the same cart from starting two executions.
	_, err := h.ddb.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: aws.String(h.idempTable),
		Item: map[string]types.AttributeValue{
			"pk":          &types.AttributeValueMemberS{Value: fmt.Sprintf("CHECKOUT#%s#%s", body.UserID, body.CartID)},
			"checkout_id": &types.AttributeValueMemberS{Value: checkoutID},
			"status":      &types.AttributeValueMemberS{Value: "PENDING"},
			"ttl":         &types.AttributeValueMemberN{Value: fmt.Sprintf("%d", time.Now().Add(24*time.Hour).Unix())},
		},
		ConditionExpression: aws.String("attribute_not_exists(pk)"),
	})
	if err != nil {
		// ConditionalCheckFailedException → cart already has an in-flight checkout
		var ccf *types.ConditionalCheckFailedException
		if errors.As(err, &ccf) {
			return idempotentResponse(ctx, h.ddb, h.idempTable, body.UserID, body.CartID)
		}
		return serverError(err)
	}

	// ── Start Step Functions execution (name = checkoutID → exactly-once) ────
	input, _ := json.Marshal(map[string]any{
		"checkout_id":     checkoutID,
		"user_id":         body.UserID,
		"cart_id":         body.CartID,
		"coupon_code":     body.CouponCode,
		"idempotency_key": checkoutID, // threaded end-to-end
	})

	_, err = h.sfnClient.StartExecution(ctx, &sfn.StartExecutionInput{
		StateMachineArn: aws.String(h.sfnArn),
		Name:            aws.String(checkoutID), // duplicate → ExecutionAlreadyExists error
		Input:           aws.String(string(input)),
	})
	if err != nil {
		var eae *sfntypes.ExecutionAlreadyExists
		if errors.As(err, &eae) {
			return idempotentResponse(ctx, h.ddb, h.idempTable, body.UserID, body.CartID)
		}
		return serverError(err)
	}

	resp, _ := json.Marshal(CheckoutResponse{CheckoutID: checkoutID, Status: "PROCESSING"})
	return events.APIGatewayProxyResponse{StatusCode: http.StatusAccepted, Body: string(resp)}, nil
}
