# git 走本地代理客户端（GUI/控制台客户端需已启动，默认监听 127.0.0.1:8888）
# 注意不要直接填 CDN 域名：CDN 不支持 CONNECT 隧道，只能由本地客户端以 WebSocket 方式转发
git config --global http.proxy http://127.0.0.1:8888
git config --global https.proxy http://127.0.0.1:8888