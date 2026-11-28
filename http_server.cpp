#include <optional>
#include <iostream>
#include <sstream>
#include <string>
#include <cstring>
#include<vector>
#include<locale.h>
#include<fstream>
#include<utility>
#include<memory>
#include<iterator>
#include <cctype>
#include <numeric>
#include <functional>
#include<cassert>
#include<stdexcept>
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




int main() {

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

    std::cout << "HTTP server on http://localhost:8080\n"; //IP:порт для нашего сервера



    while (true) {

        int client_fd = accept(listen_fd, nullptr, nullptr);
        if (client_fd < 0) { perror("accept"); continue; }

        char buf[4096]; //содержит все данные которые отправил клиент
        ssize_t n = read(client_fd, buf, sizeof(buf) - 1);
        if (n <= 0) { close(client_fd); continue; }
        buf[n] = '\0';   // чтобы работали strstr/sscanf
        

        //теперь buf содержит примерно: GET /index.html HTTP/1.1\r\nHost: localhost:8080\r\n\r\n (то что клиент ввел)
        

        if (strstr(buf, "\r\n\r\n") == nullptr) { // пришла только часть запроса — для простоты закрываем
            close(client_fd);
            continue;
        }

        char method[16], path[256], version[16];
        if (sscanf(buf, "%15s %255s %15s", method, path, version) != 3) { //парсим первую строку по пробелам и записываем результат парса
            close(client_fd);
            continue;
        }
        //после этого:
        //method = "GET" - то есть получить информацию от клиента (браузер сам ее вставил)
        //path = "/index.html" - путь по которому получаем
        //version = "HTTP/1.1" - версия протокола http (браузер сам ее вставил)

        std::string filepath = "www" + std::string(path); //www + path (путь к файлу path который находится в директории www)
        if (filepath == "www/") filepath = "www/index.html";   // "/" → index.html (если path - "/")


        int fd = open(filepath.c_str(), O_RDONLY); //открываем файл по полученному пути

        if (fd < 0) {
            // 404 Not Found
            //возвращаем сообщение что файл не найден (на сервере не существует такого файла)
            const char* resp =
                "HTTP/1.1 404 Not Found\r\n"
                "Content-Type: text/plain\r\n"
                "Content-Length: 9\r\n"
                "Connection: close\r\n"
                "\r\n"
                "Not Found";
            write(client_fd, resp, strlen(resp)); //возвращаем клиенту (браузеру) ошибку 404 (на сервере не существует такого файла)
        } else {  //файл есть на сервере
            //читаем размер
            struct stat st;
            fstat(fd, &st);
            std::size_t size = st.st_size;

            // Заголовок ответа
            char header[512];
            int hlen = snprintf(header, sizeof(header), //сообщение клиенту (браузеру) что всё прошло как надо (заголовок)
                "HTTP/1.1 200 OK\r\n"
                "Content-Type: text/html\r\n"
                "Content-Length: %zu\r\n"
                "Connection: close\r\n"
                "\r\n",
                size);

            write(client_fd, header, hlen);

            // Тело — содержимое файла (то что клиент просит ему отправить)
            std::vector<char> body(size);
            ssize_t total = 0;
            while (total < (ssize_t)size) { //в цикле записываем содержимое файла в тело
                ssize_t r = read(fd, body.data() + total, size - total);
                if (r <= 0) break;
                total += r;
            }

            write(client_fd, body.data(), total); //отправка клиенту (отправка браузеру который покажет содержимое пользователю)

            close(fd);
        }

        close(client_fd);
    }




    return 0;
}
