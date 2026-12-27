package integration

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"testing"
	"time"
)

func TestStoreListingFollowsReservations(t *testing.T) {
	s := NewStack(t)
	sale := StartSale(t, s, 1)
	gateway := sale.Gateways[0].URL
	const storeID = "sale store/%rack"
	customers := EvalSetup(t, gateway, storeID, "milk", 6, 1)
	EvalSetup(t, gateway, storeID, "bread", 0, 1)
	EvalSetup(t, gateway, "another store", "eggs", 6, 1)

	WaitForAvailability(t, gateway, storeID, "milk", "IN_STOCK", 0)
	WaitForAvailability(t, gateway, storeID, "bread", "OUT_OF_STOCK", 0)
	listing, err := storeListing(t, gateway, storeID, "")
	if err != nil || !listing.Serviceable || listing.Pagination != nil ||
		len(listing.Products) != 2 || listing.Products[0].ID != "bread" || listing.Products[1].ID != "milk" {
		t.Fatalf("guest listing: %+v, %v", listing, err)
	}
	Reserve(t, gateway, customers[0].Token, "catalog-reserve",
		reserveBody(storeID, "milk", 1), http.StatusOK, "")
	WaitForAvailability(t, gateway, storeID, "milk", "LOW_STOCK", 5)

	sale.Inventories[0].Kill(t)
	WaitForAvailability(t, gateway, storeID, "milk", "LOW_STOCK", 5)

	const route = "/api/stores/{storeId}/products"
	status, body, err := getStoreListing(t, gateway, storeID, "?in_stock=true&min_price=10000&max_price=10000&search=PRODUCT&flash_sale=false&sort=price_desc&limit=1")
	if err != nil || status != http.StatusOK {
		t.Fatalf("filtered listing: HTTP %d, %v", status, err)
	}
	validateOpenAPIResponse(t, route, http.MethodGet, status, string(body))
	if err := json.Unmarshal(body, &listing); err != nil {
		t.Fatal(err)
	}
	if len(listing.Products) != 1 || listing.Products[0].ID != "milk" ||
		listing.Pagination == nil || listing.Pagination.Total != 1 || listing.Pagination.TotalPages != 1 {
		t.Fatalf("stock filter must run before paging: %s", body)
	}
	for _, invalid := range []string{"?page=0", "?limit=101", "?sort=invalid", "?min_price=100&max_price=99"} {
		status, body, err := getStoreListing(t, gateway, storeID, invalid)
		if err != nil || status != http.StatusBadRequest {
			t.Fatalf("invalid query %s: want HTTP 400, got %d: %s (%v)", invalid, status, body, err)
		}
		validateOpenAPIResponse(t, route, http.MethodGet, status, string(body))
	}
}

type listedProduct struct {
	ID           string `json:"id"`
	StoreID      string `json:"store_id"`
	Availability string `json:"availability"`
	RemainingQty *int64 `json:"remaining_qty"`
}

type storeProducts struct {
	Serviceable bool            `json:"serviceable"`
	Products    []listedProduct `json:"products"`
	Pagination  *struct {
		Total      int `json:"total"`
		TotalPages int `json:"total_pages"`
	} `json:"pagination"`
}

func storeListing(t *testing.T, gateway, storeID, query string) (storeProducts, error) {
	t.Helper()
	status, body, err := getStoreListing(t, gateway, storeID, query)
	if err != nil {
		return storeProducts{}, err
	}
	if status != http.StatusOK {
		return storeProducts{}, fmt.Errorf("HTTP %d", status)
	}
	var listing storeProducts
	err = json.Unmarshal(body, &listing)
	return listing, err
}

func getStoreListing(t *testing.T, gateway, storeID, query string) (int, []byte, error) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet,
		gateway+"/api/stores/"+url.PathEscape(storeID)+"/products"+query, nil)
	if err != nil {
		return 0, nil, err
	}
	resp, err := (&http.Client{Timeout: time.Second}).Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	return resp.StatusCode, body, err
}

// WaitForAvailability polls the guest listing until one projected stock state
// is visible. qty must be zero when the response should omit remaining_qty.
func WaitForAvailability(t *testing.T, gateway, storeID, productID, state string, qty int64) {
	t.Helper()
	var listing storeProducts
	var err error
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("last listing for %s/%s: %+v, %v", storeID, productID, listing, err)
		}
	})
	// Long enough for a consumer to reconnect and a heartbeat to arrive.
	Eventually(t, 30*time.Second, func() bool {
		listing, err = storeListing(t, gateway, storeID, "")
		for _, product := range listing.Products {
			if err == nil && listing.Serviceable && product.ID == productID &&
				product.StoreID == storeID && product.Availability == state {
				if qty == 0 {
					return product.RemainingQty == nil
				}
				return product.RemainingQty != nil && *product.RemainingQty == qty
			}
		}
		return false
	})
}
