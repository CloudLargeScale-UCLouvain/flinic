librdmaconnection.so: target/c/rdma_connection.o
	gcc -shared -fPIC -o target/librdmaconnection.so target/c/rdma_connection.o -lc -libverbs -lrdmacm

target/c/rdma_connection.o: src/main/c/rdma_connection.c
	@mkdir -p $(@D)
	gcc -c -fPIC -I/usr/lib/jvm/java-17-openjdk-amd64/include -I/usr/lib/jvm/java-17-openjdk-amd64/include/linux -I/etinfo/users2/mvanliefde/Research/kafka-rdma/src/ src/main/c/rdma_connection.c -o target/c/rdma_connection.o -libverbs -lrdmacm

