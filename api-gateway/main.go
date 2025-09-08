// api-gateway/main.go
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"sync"

	"github.com/gorilla/mux"
	consulapi "github.com/hashicorp/consul/api"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "practical-three/proto/gen/proto"
)

// Service names registered in Consul
const (
	usersServiceName    = "users-service"
	productsServiceName = "products-service"
)

// Discover a service address from Consul
func discoverService(consul *consulapi.Client, serviceName string) (string, error) {
	services, _, err := consul.Health().Service(serviceName, "", true, nil)
	if err != nil || len(services) == 0 {
		return "", fmt.Errorf("service %s not found in Consul", serviceName)
	}
	svc := services[0].Service
	return fmt.Sprintf("%s:%d", svc.Address, svc.Port), nil
}


// A struct to hold the aggregated data
type UserPurchaseData struct {
	User    *pb.User    `json:"user"`
	Product *pb.Product `json:"product"`
}


func main() {
	// Connect to Consul
	consulConfig := consulapi.DefaultConfig()
	consulConfig.Address = "consul:8500"
	consulClient, err := consulapi.NewClient(consulConfig)
	if err != nil {
		log.Fatalf("Failed to connect to Consul: %v", err)
	}

	r := mux.NewRouter()
	// User routes
	r.HandleFunc("/api/users", func(w http.ResponseWriter, r *http.Request) {
		handleUserWithConsul(w, r, consulClient, "create")
	}).Methods("POST")
	r.HandleFunc("/api/users/{id}", func(w http.ResponseWriter, r *http.Request) {
		handleUserWithConsul(w, r, consulClient, "get")
	}).Methods("GET")
	// Product routes
	r.HandleFunc("/api/products", func(w http.ResponseWriter, r *http.Request) {
		handleProductWithConsul(w, r, consulClient, "create")
	}).Methods("POST")
	r.HandleFunc("/api/products/{id}", func(w http.ResponseWriter, r *http.Request) {
		handleProductWithConsul(w, r, consulClient, "get")
	}).Methods("GET")

	// The new endpoint to get combined data
	r.HandleFunc("/api/purchases/user/{userId}/product/{productId}", func(w http.ResponseWriter, r *http.Request) {
		getPurchaseDataHandlerWithConsul(w, r, consulClient)
	}).Methods("GET")

	log.Println("API Gateway listening on port 8080...")
	http.ListenAndServe(":8080", r)
}


// User Handlers with Consul
func handleUserWithConsul(w http.ResponseWriter, r *http.Request, consul *consulapi.Client, action string) {
	addr, err := discoverService(consul, usersServiceName)
	if err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	conn, err := grpc.Dial(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		http.Error(w, "Failed to connect to user service", http.StatusServiceUnavailable)
		return
	}
	defer conn.Close()
	client := pb.NewUserServiceClient(conn)

	switch action {
	case "create":
		var req pb.CreateUserRequest
		json.NewDecoder(r.Body).Decode(&req)
		res, err := client.CreateUser(context.Background(), &req)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(res.User)
	case "get":
		vars := mux.Vars(r)
		id := vars["id"]
		res, err := client.GetUser(context.Background(), &pb.GetUserRequest{Id: id})
		if err != nil {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(res.User)
	}
}

// Product Handlers with Consul
func handleProductWithConsul(w http.ResponseWriter, r *http.Request, consul *consulapi.Client, action string) {
	addr, err := discoverService(consul, productsServiceName)
	if err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	conn, err := grpc.Dial(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		http.Error(w, "Failed to connect to product service", http.StatusServiceUnavailable)
		return
	}
	defer conn.Close()
	client := pb.NewProductServiceClient(conn)

	switch action {
	case "create":
		var req pb.CreateProductRequest
		json.NewDecoder(r.Body).Decode(&req)
		res, err := client.CreateProduct(context.Background(), &req)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(res.Product)
	case "get":
		vars := mux.Vars(r)
		id := vars["id"]
		res, err := client.GetProduct(context.Background(), &pb.GetProductRequest{Id: id})
		if err != nil {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(res.Product)
	}
}

// Composite Handler with Consul
func getPurchaseDataHandlerWithConsul(w http.ResponseWriter, r *http.Request, consul *consulapi.Client) {
	vars := mux.Vars(r)
	userId := vars["userId"]
	productId := vars["productId"]

	userAddr, err := discoverService(consul, usersServiceName)
	if err != nil {
		http.Error(w, "User service unavailable", http.StatusServiceUnavailable)
		return
	}
	productAddr, err := discoverService(consul, productsServiceName)
	if err != nil {
		http.Error(w, "Product service unavailable", http.StatusServiceUnavailable)
		return
	}

	var wg sync.WaitGroup
	var user *pb.User
	var product *pb.Product
	var userErr, productErr error

	wg.Add(2)

	go func() {
		defer wg.Done()
		conn, err := grpc.Dial(userAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			userErr = err
			return
		}
		defer conn.Close()
		client := pb.NewUserServiceClient(conn)
		res, err := client.GetUser(context.Background(), &pb.GetUserRequest{Id: userId})
		if err != nil {
			userErr = err
			return
		}
		user = res.User
	}()

	go func() {
		defer wg.Done()
		conn, err := grpc.Dial(productAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			productErr = err
			return
		}
		defer conn.Close()
		client := pb.NewProductServiceClient(conn)
		res, err := client.GetProduct(context.Background(), &pb.GetProductRequest{Id: productId})
		if err != nil {
			productErr = err
			return
		}
		product = res.Product
	}()

	wg.Wait()

	if userErr != nil || productErr != nil {
		http.Error(w, "Could not retrieve all data", http.StatusNotFound)
		return
	}

	purchaseData := UserPurchaseData{
		User:    user,
		Product: product,
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(purchaseData)
}