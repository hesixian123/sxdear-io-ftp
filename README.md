查看 ftp 连接数：netstat -an | grep :21 | grep ESTABLISHED | wc -l

chown -R hsx:hsx /var/ftp/hsx  # 将目录所有者设为 FTP 用户

systemctl restart vsftpd # 重启

systemctl status minio