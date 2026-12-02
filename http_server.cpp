#include <optional>
#include <iostream>
#include <sstream>
#include <string>
#include <cstring>
#include <vector>
#include <cmath>
#include<locale.h>
#include<fstream>
#include<utility>
#include<memory>
#include<algorithm>
#include<iterator>
#include <cctype>
#include <numeric>
#include<stack>
#include<queue>
#include<unordered_map>
#include <functional>
#include<cassert>
#include<thread>
#include<mutex>
#include<stdexcept>
#include<atomic>
#include <condition_variable>
#include<memory_resource>
#include <fcntl.h>
#include <unistd.h>
#include <sys/mman.h> 
#include <sys/stat.h>
#include <cstdio>
#include <cerrno>
#include <exception>
#include <stdexcept>
#include <csignal>
#include <sys/wait.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <sys/epoll.h>
#include <liburing.h>



//RAII оболочка для client_fd и file_fd
struct FdGuard {
    int fd = -1;
    explicit FdGuard(int f) { fd = f; }
    FdGuard() = default;

    ~FdGuard() {
        if (fd != -1) close(fd);
    }

    FdGuard(const FdGuard& fdg) = delete;
    FdGuard& operator =(const FdGuard& fdg) = delete;

    FdGuard(FdGuard&& fdg) noexcept {
        if (fd != -1) close(fd);
        fd = fdg.fd;
        fdg.fd = -1;
    }

    FdGuard& operator =(FdGuard&& fdg) noexcept {
        if (this != &fdg) {
            if (fd != -1) close(fd);
            fd = fdg.fd;
            fdg.fd = -1;
        }
        return *this;
    }

    int get() {
        return fd;
    }

};




std::size_t CHUNK_SIZE = 1 << 20; //сколько максимум байт можем прочитать за один раз

//enum типов операций которые мы отправляем ядру
enum class OpType { ACCEPT, RECV, SEND, FILE_OPEN, FILE_READ };


//структура данных которая содержит информацию о конкретном клиенте
struct ClientContext {
    FdGuard file_fd;
    OpType op;
    FdGuard client_fd;
    char buf[1 << 20];
    std::size_t file_size;

    const char* path;


    char header[512];
    int send_ph;
    int header_size;


    std::size_t file_offset;

    bool resend = false;
    bool head_was_send = false;

    std::string request_buffer;
};



//определить тип данных в файле по его расширению
const char* get_content_type(const char* path) {
    const char* ext = strrchr(path, '.'); // ищем последнюю точку
    if (!ext) return "application/octet-stream"; // если нет расширения — бинарный файл

    // Приводим к нижнему регистру вручную, чтобы не тянуть <cctype> в каждый кусок кода,
    // но можно и через tolower, если хочешь.
    if (strcmp(ext, ".html") == 0 || strcmp(ext, ".htm") == 0)
        return "text/html";
    if (strcmp(ext, ".css") == 0)
        return "text/css";
    if (strcmp(ext, ".js") == 0)
        return "application/javascript";
    if (strcmp(ext, ".json") == 0)
        return "application/json";
    if (strcmp(ext, ".png") == 0)
        return "image/png";
    if (strcmp(ext, ".jpg") == 0 || strcmp(ext, ".jpeg") == 0)
        return "image/jpeg";
    if (strcmp(ext, ".gif") == 0)
        return "image/gif";
    if (strcmp(ext, ".svg") == 0)
        return "image/svg+xml";

    return "application/octet-stream";
}




//отправка заголовка с ошибкой 404
void send_err_404 (ClientContext* ctx) {
    const char* body = "<h>404 Not Found</h1>";
    std::size_t body_len = strlen(body);
        
    int hlen = snprintf(ctx->header, sizeof(ctx->header),
    "HTTP/1.1 404 Not Found\r\n"
    "Content-Type: text/html\r\n"
    "Content-Length: %zu\r\n"
    "Connection: close\r\n"
    "\r\n"
    "%s",
    body_len, body);

    if (hlen > 0 && static_cast<std::size_t>(hlen) < sizeof(ctx->header)) {
        write(ctx->client_fd.get(), ctx->header, hlen);
    }

    close(ctx->client_fd.get());

    delete ctx;
}











//функция инициализации клиента (получение client_fd)
void submit_accept (int listen_fd, struct io_uring* ring) { //функция помошник для избежания дублирования кода
    struct io_uring_sqe* sqe = io_uring_get_sqe(ring); //слот для новой задачи
    if (!sqe) { //если SQ переполнена (надо выполнить задачи из неё и она освободиться, нотут мы просто печатаем сообщение и выходим из функции)
        fprintf(stderr, "SQ full!\n");
        return;
    }

    //ClientContext который потом прикрепим к задаче
    std::unique_ptr<ClientContext> ctx = std::make_unique<ClientContext>();
    ctx->client_fd.fd = -1;
    ctx->op = OpType::ACCEPT;

    io_uring_prep_accept(sqe, listen_fd, nullptr, nullptr, 0);//помещаем задачу в слот
    io_uring_sqe_set_data(sqe, ctx.release()); //прикрепляем
    int ret = io_uring_submit(ring); //отправляем задачу ядру
    if (ret < 0) {
        perror("Error of io_uring_submit");
        exit(0);
    }

}


//функция получения данных от клиента (recv) получаем путь к файлу который нужно отправить клиенту
void submit_recv (int client_fd, struct io_uring* ring, ClientContext *ctx) {
    
    ctx->op = OpType::RECV;
    ctx->client_fd.fd = client_fd;

    struct io_uring_sqe *sqe = io_uring_get_sqe(ring); //слот для задачи

    io_uring_sqe_set_data(sqe, ctx); //прикрепляем
    io_uring_prep_recv(sqe, client_fd, ctx->buf, sizeof(ctx->buf), 0); //читаем данные клиента в буфер ctx->buf
    io_uring_submit(ring); //отправляем задачу ядру
}


//открываем файл по пути который передал клиент (получаем file_fd)
void submit_open_file (struct io_uring* ring, ClientContext* ctx, std::size_t bytes) {
    ctx->op = OpType::FILE_OPEN;

    //парсим первую строку входных данных от клиента
    std::istringstream iss(ctx->request_buffer);
    char meth[16] = "", path[256] = "";
    if (!(iss >> meth >> path) || std::string(meth) != "GET") {
        // отправить 400/405 и закрыть клиента

    }


    std::string final_path = "www" + std::string(path);
    if (final_path == "www/") final_path = "www/index.html";

    ctx->path = final_path.c_str();

    std::fill(std::begin(ctx->buf), std::end(ctx->buf), '\0'); //очищаем буфер (т.к. мы потом собираемся заполнять его новыми данными)

    //отправляем задачу открыть файл по переданному пути
    struct io_uring_sqe *sqe = io_uring_get_sqe(ring);

    io_uring_sqe_set_data(sqe, ctx);
    io_uring_prep_openat(sqe, AT_FDCWD, final_path.c_str(), O_RDONLY, 0);
    io_uring_submit(ring);

}


//читаем содержимое открытого файла в буфер структуры (чтобы потом отправить клиенту)
void submit_copy_file_to_buf (struct io_uring* ring, ClientContext* ctx) {
    ctx->op = OpType::FILE_READ;

    //добавляем в структуру размер открытого файла
    struct stat st;
    fstat(ctx->file_fd.get(), &st);
    ctx->file_size = st.st_size;


    if (ctx->file_size > CHUNK_SIZE + ctx->file_offset) ctx->resend = true; //ставим resend = true если размер файла больше размера чанка


    struct io_uring_sqe *sqe = io_uring_get_sqe(ring);

    if (!sqe) {
        fprintf(stderr, "submit_copy_file_to_buf: SQ full\n");
        return;
    }

    io_uring_sqe_set_data(sqe, ctx);
    io_uring_prep_read(sqe, ctx->file_fd.get(), ctx->buf, ctx->file_size, 0);
    io_uring_submit(ring);

}



//отправляем заголовок
void submit_send_header (struct io_uring* ring, ClientContext* ctx) {
    ctx->op = OpType::SEND;

    const char* content_type = get_content_type(ctx->path); 
    
    int hlen = snprintf(ctx->header, sizeof(ctx->header),
    "HTTP/1.1 200 OK\r\n"
    "Content-Type: %s\r\n"
    "Content-Length: %ld\r\n"
    "Connection: close\r\n"
    "\r\n",
    content_type, ctx->file_size);

    ctx->header_size = hlen;
    ctx->send_ph = 0;

    struct io_uring_sqe* sqe = io_uring_get_sqe(ring);
    io_uring_sqe_set_data(sqe, ctx);
    io_uring_prep_send(sqe, ctx->client_fd.get(), ctx->header, ctx->header_size, 0);
    io_uring_submit(ring);

}


//отправить клиенту содержимое файла
void submit_send_body (struct io_uring* ring, ClientContext* ctx) {
    ctx->op = OpType::SEND;
    ctx->send_ph = 1;
    
    struct io_uring_sqe *sqe = io_uring_get_sqe(ring);
    io_uring_sqe_set_data(sqe, ctx);
    io_uring_prep_send(sqe, ctx->client_fd.get(), ctx->buf, ctx->file_size, 0);
    io_uring_submit(ring);
}









int main() {

    //создаём сокет -> привязываем к localhost:port -> listen

    int listen_fd = socket(AF_INET, SOCK_STREAM, 0);

    int opt = 1;
    setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(8080);
    addr.sin_addr.s_addr = INADDR_ANY;

    if (bind(listen_fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
        perror("Error of bind");
        return 1;
    }

    listen(listen_fd, SOMAXCONN);

    //инициализация io_uring
    struct io_uring ring{};
    io_uring_queue_init(4096, &ring, 0);


    std::cout << "server is listening on localhost 8080\n";


    submit_accept(listen_fd, &ring);



    //главный цикл
    while (true) {

        io_uring_cqe *cqe;
        int res_wait = io_uring_wait_cqe(&ring, &cqe);
        if (res_wait < 0) break;

        int res = cqe->res;
        std::unique_ptr<ClientContext> ctx (static_cast<ClientContext*>(io_uring_cqe_get_data(cqe)));
        io_uring_cqe_seen(&ring, cqe);

        switch (ctx->op) {


        case OpType::ACCEPT:
            if (res < 0) {
                fprintf(stderr, "accept: %s\n", strerror(-res));
            } else {
                printf("new client: fd=%d\n", res);
                submit_recv(res, &ring, ctx.release());
            }
            submit_accept(listen_fd, &ring);
            break;



        case OpType::RECV:


            if (res < 0) { //ошибка
                fprintf(stderr, "recv fd=%d: %s\n", ctx->client_fd.get(), strerror(-res));
            } else if (res == 0) { //EOF (клиент отключился)
                printf("client fd=%d disconnected\n", ctx->client_fd.get());
            } else { 
                ctx->request_buffer += ctx->buf;
                if (ctx->request_buffer.find("\r\n\r\n") != std::string::npos) {
                    submit_open_file(&ring, ctx.release(), res);
                } else {
                    submit_recv(ctx->client_fd.get(), &ring, ctx.release());
                }
            } 

            break;



        case OpType::FILE_OPEN: //получили file_fd

            if (res < 0) { 
                
                send_err_404(ctx.release());

                break;
            }


            if (res < 3) {                                     // ← fd=0/1/2 — не файл
                fprintf(stderr, "FILE_OPEN: suspicious fd=%d\n", res);
                break;
            }

            ctx->file_fd.fd = res;

            submit_copy_file_to_buf(&ring, ctx.release());

            break;



        case OpType::FILE_READ: //прочитали содержимое файла в ctx->buf
            
            if (res < 0) { perror("Error of reading file"); break; }
            if (res == 0) { std::cout << "Client disconnected\n"; break; }

            ctx->file_offset += res;

            if (!ctx->head_was_send) {
                submit_send_header(&ring, ctx.release()); //отправка заголовка если он ещё не был отправлен

            } else {
                submit_send_body(&ring, ctx.release()); //доотправка данных если file_size > CHUNK_SIZE
            }

            break;



        case OpType::SEND: //отправили данные (заголовок или содержимое файла)
        
            if (res < 0) {
                fprintf(stderr, "SEND: %s\n", strerror(-res));
                break;
            }

            if (ctx->send_ph == 1 && ctx->resend) { //если заголовок уже отправили и флаг ctx->resend == true
                submit_copy_file_to_buf(&ring, ctx.release());
            } else if (ctx->send_ph == 0) { 
                ctx->head_was_send = true;
                submit_send_body(&ring, ctx.release());
            }

            break;

        }

    }

    

    io_uring_queue_exit(&ring);
    close(listen_fd);



    return 0;
}
