package main

// The sale of the evaluation brief: 20 products in 5 categories, half of
// them flash, at 500 dark stores around Bengaluru with 10 localities and
// 50,000 units of stock. IDs are deterministic so a rerun recognizes the
// rows it already created.

import (
	"fmt"

	"github.com/google/uuid"
)

const (
	cityName  = "Bengaluru"
	centerLat = 12.9716
	centerLng = 77.5946
)

// seedNamespace fixes the generated category UUIDs across runs.
var seedNamespace = uuid.NewSHA1(uuid.NameSpaceOID, []byte("blinkut.seed"))

type seedCategory struct {
	name, imageURL string
}

var seedCategories = []seedCategory{
	{"Dairy", "/images/categories/dairy.webp"},
	{"Bakery", "/images/categories/bakery.webp"},
	{"Produce", "/images/categories/produce.webp"},
	{"Beverages", "/images/categories/beverages.webp"},
	{"Snacks", "/images/categories/snacks.webp"},
}

func categoryID(i int) uuid.UUID {
	return uuid.NewSHA1(seedNamespace, []byte("category:"+seedCategories[i].name))
}

type seedProduct struct {
	name, brand       string
	quantity          float64
	unit              string
	mrp, sellingPrice int64
	flash             bool
	category          int
}

// seedProducts is the sale's catalog. Entries alternate flash and
// non-flash, and prices always satisfy 0 <= sellingPrice <= mrp.
var seedProducts = []seedProduct{
	{"Amul Taaza Milk", "Amul", 500, "ml", 3500, 3000, true, 0},
	{"Amul Butter", "Amul", 100, "g", 6200, 5600, false, 0},
	{"Nandini Curd", "Nandini", 400, "g", 3000, 2700, true, 0},
	{"Nandini Paneer", "Nandini", 200, "g", 9500, 8500, false, 0},
	{"Britannia Brown Bread", "Britannia", 400, "g", 5000, 4500, true, 1},
	{"Britannia Cake", "Britannia", 250, "g", 4000, 3400, false, 1},
	{"English Oven Bun", "English Oven", 6, "pcs", 3000, 2500, true, 1},
	{"McVities Digestive", "McVities", 250, "g", 7000, 6200, false, 1},
	{"Banana Robusta", "Fresh", 500, "g", 4500, 3600, true, 2},
	{"Tomato Hybrid", "Fresh", 500, "g", 3500, 2800, false, 2},
	{"Onion", "Fresh", 1000, "g", 6000, 5000, true, 2},
	{"Cucumber", "Fresh", 500, "g", 3000, 2400, false, 2},
	{"Coca Cola", "Coca Cola", 750, "ml", 4500, 3800, true, 3},
	{"Tetley Green Tea", "Tetley", 250, "g", 8500, 7400, false, 3},
	{"Real Mixed Juice", "Real", 1000, "ml", 9000, 8000, true, 3},
	{"Bisleri Water", "Bisleri", 2000, "ml", 4000, 3300, false, 3},
	{"Lay's Classic Salted", "Lay's", 52, "g", 2500, 2000, true, 4},
	{"Kurkure Masala", "Kurkure", 90, "g", 3500, 3000, false, 4},
	{"Haldiram's Bhujia", "Haldiram's", 400, "g", 9500, 8600, true, 4},
	{"Cadbury Dairy Milk", "Cadbury", 50, "g", 4500, 4000, false, 4},
}

// seedProductID is opaque TEXT, like every store and product ID.
func seedProductID(i int) string { return fmt.Sprintf("product-%02d", i+1) }

type seedLocality struct {
	name      string
	latitude  float64
	longitude float64
}

var seedLocalities = []seedLocality{
	{"Indiranagar", 12.9719, 77.6412},
	{"Koramangala", 12.9352, 77.6245},
	{"Whitefield", 12.9698, 77.7500},
	{"HSR Layout", 12.9116, 77.6389},
	{"Jayanagar", 12.9299, 77.5826},
	{"Malleshwaram", 13.0055, 77.5692},
	{"Hebbal", 13.0358, 77.5970},
	{"Electronic City", 12.8452, 77.6602},
	{"Yelahanka", 13.1005, 77.5963},
	{"Banashankari", 12.9250, 77.5667},
}

func localityID(i int) string { return fmt.Sprintf("locality-%02d", i+1) }

// storeSpread places stores deterministically within a few kilometres of
// the centre, all inside the maximum supported delivery radius.
func storeSpread(i int) (lat, lng float64) {
	return centerLat + float64((i*37)%100-50)*0.0009,
		centerLng + float64((i*61)%100-50)*0.0009
}

func storeID(i int) string      { return fmt.Sprintf("store-%03d", i+1) }
func storeName(i int) string    { return fmt.Sprintf("Blinkut Dark Store %03d", i+1) }
func localityName(i int) string { return seedLocalities[i].name }
