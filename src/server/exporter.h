#pragma once

#include <string>
#include "../io/event_loop.h"
#include "../io/task.h"

// Deschide portul exporterului Prometheus; -1 = nu s-a putut (deja logat), serverul merge
// fara el. SEC-8: bind_ip vine din SOMNIUM_METRICS_BIND (implicit 127.0.0.1)
int listen_metrics(int port, const std::string& bind_ip);

// Raspunde la scrape-uri, cate unul odata
io::Job serve_metrics(io::EventLoop& loop, int listen_fd);
