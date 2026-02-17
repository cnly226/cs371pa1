/*
# Copyright 2025 University of Kentucky
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
# SPDX-License-Identifier: Apache-2.0
*/

/* 
Please specify the group members here

# Student #1: Noah Lykins

*/

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <pthread.h>

#define MAX_EVENTS 64
#define MESSAGE_SIZE 16
#define DEFAULT_CLIENT_THREADS 4

char *server_ip = "127.0.0.1";
int server_port = 12345;
int num_client_threads = DEFAULT_CLIENT_THREADS;
int num_requests = 1000000;

/*
 * This structure is used to store per-thread data in the client
 */
typedef struct {
    int epoll_fd;        /* File descriptor for the epoll instance, used for monitoring events on the socket. */
    int socket_fd;       /* File descriptor for the client socket connected to the server. */
    long long total_rtt; /* Accumulated Round-Trip Time (RTT) for all messages sent and received (in microseconds). */
    long total_messages; /* Total number of messages sent and received. */
    float request_rate;  /* Computed request rate (requests per second) based on RTT and total messages. */
} client_thread_data_t;

/*
 * This function runs in a separate client thread to handle communication with the server
 */
void *client_thread_func(void *arg) {
    client_thread_data_t *data = (client_thread_data_t *)arg;
    struct epoll_event event, events[MAX_EVENTS];
    char send_buf[MESSAGE_SIZE] = "ABCDEFGHIJKMLNOP"; /* Send 16-Bytes message every time */
    char recv_buf[MESSAGE_SIZE];
    struct timeval start, end;

    // Hint 1: register the "connected" client_thread's socket in the its epoll instance
    // Hint 2: use gettimeofday() and "struct timeval start, end" to record timestamp, which can be used to calculated RTT.

    // Update epoll with socket and to be able to watch for sending and receiving of data
    event.events = EPOLLIN;
    if (epoll_ctl(data->epoll_fd, EPOLL_CTL_ADD, data->socket_fd, &event) < 0) {
        perror("Client epoll update failed, exiting");
        close(data->epoll_fd);
        close(data->socket_fd);
        exit(EXIT_FAILURE);
    }

    // Send and subsequently receive num_requests messages to and from the server
    for (data->total_messages = 0; data->total_messages < num_requests; data->total_messages++) {
        /* TODO:
        * It sends messages to the server, waits for a response using epoll,
        * and measures the round-trip time (RTT) of this request-response.
        */

        // Take gettimeofday timestamps before and after send & receive, RTT = receive's endtime - send's starttime
        gettimeofday(&start, NULL);
        if (send(data->socket_fd, send_buf, MESSAGE_SIZE, 0) < 0) {
            perror("Client sending failed, exiting");
            exit(EXIT_FAILURE);
        }

        // Use epoll to wait for response
        if (epoll_wait(data->epoll_fd, events, MAX_EVENTS, -1) < 0) {
            perror("Client epoll wait failed, exiting");
            exit(EXIT_FAILURE);
        }

        // If response is data from the server, client will receive it
        if (events[0].events & EPOLLIN) {

            if (recv(data->socket_fd, recv_buf, MESSAGE_SIZE, 0) < 0) {
                perror("Client message reception failed, exiting");
                exit(EXIT_FAILURE);
            }

            gettimeofday(&end, NULL);
            data->total_rtt += (end.tv_sec * 1e6 + end.tv_usec ) - (start.tv_sec * 1e6  + start.tv_usec); // Total RTT in microseconds, sum of every message's RTT
        }
        // Other events are unexpected
        else {
            printf("Unexpected message received, exiting");
            exit(EXIT_FAILURE);
        }
    }

    /* TODO:
    * The function exits after sending and receiving a predefined number of messages (num_requests). 
    * It calculates the request rate based on total messages and RTT
    */
    data->request_rate = data->total_messages / (data->total_rtt / 1e6); // Request rate in seconds
    return NULL;
}

/*
 * This function orchestrates multiple client threads to send requests to a server,
 * collect performance data of each threads, and compute aggregated metrics of all threads.
 */
void run_client() {
    pthread_t threads[num_client_threads];
    client_thread_data_t thread_data[num_client_threads];
    struct sockaddr_in server_addr;
    socklen_t server_addr_len = sizeof(server_addr);

    /* TODO:
     * Create sockets and epoll instances for client threads
     * and connect these sockets of client threads to the server
     */
    
    // Set up sockets for each thread and their address, port, and family values
    int client_sockets[num_client_threads], client_epolls[num_client_threads];
    inet_pton(AF_INET, server_ip, &server_addr.sin_addr); // use pton to convert server address from char* to an IPv4 value
    server_addr.sin_port = htons(server_port); // use htons to convert port value into network format
    server_addr.sin_family = AF_INET;

    for (int i = 0; i < num_client_threads; i++) {

        // Socket creation
        if ((client_sockets[i] = socket(AF_INET, SOCK_STREAM, 0)) < 0) {
            perror("Client socket creation failed, exiting");
            close(client_sockets[i]);
            exit(EXIT_FAILURE);
        }

        // Connect socket to server
        if (connect(client_sockets[i], (struct sockaddr*)&server_addr, server_addr_len) < 0) {
            perror("Client socket connection failed, exiting");
            close(client_sockets[i]);
            exit(EXIT_FAILURE);
        }
        
        // Epoll creation and socket connection
        if ((client_epolls[i] = epoll_create1(EPOLL_CLOEXEC)) < 0) {
            perror("Client epoll creation failed, exiting");
            exit(EXIT_FAILURE);
        }

        // Hint: use thread_data to save the created socket and epoll instance for each thread
        // You will pass the thread_data to pthread_create() as below

        // Populate thread_data's members with socket and epoll fds, initialize fresh values for the metrics
        thread_data[i].epoll_fd = client_epolls[i];
        thread_data[i].socket_fd = client_sockets[i];
        thread_data[i].total_rtt = 0;
        thread_data[i].total_messages = 0;
        thread_data[i].request_rate = 0;

        pthread_create(&threads[i], NULL, client_thread_func, &thread_data[i]);
    }
    

    /* TODO:
     * Wait for client threads to complete and aggregate metrics of all client threads
     */
    long long total_rtt = 0;
    long total_messages = 0;
    float total_request_rate = 0;

    // Join client threads once complete, aggregate metrics, and close socket, epoll file descriptors since they're done being used
    for (int i = 0; i < num_client_threads; i++) {
        pthread_join(threads[i], NULL);

        total_rtt += thread_data[i].total_rtt;
        total_messages += thread_data[i].total_messages;
        total_request_rate += thread_data[i].request_rate;

        close(thread_data[i].socket_fd);
        close(thread_data[i].epoll_fd);
    }

    printf("Average RTT: %lld us\n", total_rtt / total_messages); // Average RTT in microseconds
    printf("Total Request Rate: %f messages/s\n", total_request_rate); // Total request rate in seconds
    printf("Total Messages Sent: %ld messages\n", total_messages); // Total messages sent as a sanity check
}

void run_server() {
    /* TODO:
     * Server creates listening socket and epoll instance.
     * Server registers the listening socket to epoll
     */

    // Socket creation
    int server_socket, server_epoll;
    struct sockaddr_in server_addr;
    socklen_t server_addr_len = sizeof(server_addr);

    if ((server_socket = socket(AF_INET, SOCK_STREAM, 0)) < 0) {
        perror("Server socket creation failed, exiting");
        close(server_socket);
        exit(EXIT_FAILURE);
    }

    // Set up socket's address, port, and family values
    inet_pton(AF_INET, server_ip, &server_addr.sin_addr); // use pton to convert server address from char* to an IPv4 value
    server_addr.sin_port = htons(server_port); // use htons to convert port value into network format
    server_addr.sin_family = AF_INET;

    // Socket binding
    if (bind(server_socket, (struct sockaddr*)&server_addr, server_addr_len) < 0) {
        perror("Server socket binding failed, exiting");
        close(server_socket);
        exit(EXIT_FAILURE);
    }

    //Socket request listening
    if (listen(server_socket, SOMAXCONN) < 0) {
        perror("Server socket listen failed, exiting");
        close(server_socket);
        exit(EXIT_FAILURE);
    }

    // Epoll creation
    if ((server_epoll = epoll_create1(EPOLL_CLOEXEC)) < 0) {
        perror("Server epoll creation failed, exiting");
        exit(EXIT_FAILURE);
    }

    // Socket connection
    struct epoll_event event;
    event.events = EPOLLIN;
    event.data.fd = server_socket;
    if (epoll_ctl(server_epoll, EPOLL_CTL_ADD, server_socket, &event)) {
        perror("Server epoll connection failed, exiting");
        close(server_socket);
        exit(EXIT_FAILURE);
    }

    /* Server's run-to-completion event loop */
    struct epoll_event events[MAX_EVENTS];
    while (1) {
        /* TODO:
         * Server uses epoll to handle connection establishment with clients
         * or receive the message from clients and echo the message back
         */
        int n_events;
        if ((n_events = epoll_wait(server_epoll, events, MAX_EVENTS, -1)) < 0) {
            perror("Server epoll wait failed, exiting");
            close(server_socket);
            exit(EXIT_FAILURE);
        }

        // Handle each new event
        for (int i = 0; i < n_events; i++) {

            // If event is a new client requesting connection, accept it
            if (events[i].data.fd == server_socket) { 
                struct sockaddr_in client_addr;
                socklen_t client_addr_len = sizeof(client_addr);
                int client_fd = accept(server_socket, (struct sockaddr*)&client_addr, &client_addr_len);

                if (client_fd < 0) {
                    perror("Server client accept failed, exiting");
                    close(server_socket);
                    exit(EXIT_FAILURE);
                }

                // Update server epoll with new client socket
                struct epoll_event client_event;
                client_event.events = EPOLLIN;
                client_event.data.fd = client_fd;
                if (epoll_ctl(server_epoll, EPOLL_CTL_ADD, client_fd, &client_event) < 0) {
                    perror("Client epoll connection failed, exiting");
                    close(client_fd);
                    exit(EXIT_FAILURE);
                }
            }
            // If event is an existing client's request, receive it and echo it
            else {
                int client_fd = events[i].data.fd;
                char buf[MESSAGE_SIZE];
                int bytes_read = read(client_fd, buf, MESSAGE_SIZE);

                // If the bytes received are positive then echo the message
                if (bytes_read > 0) {
                    write(client_fd, buf, bytes_read);
                }
                // If the bytes received are 0, then the client is done
                else if (bytes_read == 0) {
                    epoll_ctl(server_epoll, EPOLL_CTL_DEL, client_fd, NULL);
                    close(client_fd);
                }
                else {
                    perror("Client read failed, exiting");
                    epoll_ctl(server_epoll, EPOLL_CTL_DEL, client_fd, NULL);
                    close(client_fd);
                }
            }
        }
    }
}

int main(int argc, char *argv[]) {
    if (argc > 1 && strcmp(argv[1], "server") == 0) {
        if (argc > 2) server_ip = argv[2];
        if (argc > 3) server_port = atoi(argv[3]);

        run_server();
    } else if (argc > 1 && strcmp(argv[1], "client") == 0) {
        if (argc > 2) server_ip = argv[2];
        if (argc > 3) server_port = atoi(argv[3]);
        if (argc > 4) num_client_threads = atoi(argv[4]);
        if (argc > 5) num_requests = atoi(argv[5]);

        run_client();
    } else {
        printf("Usage: %s <server|client> [server_ip server_port num_client_threads num_requests]\n", argv[0]);
    }

    return 0;
}