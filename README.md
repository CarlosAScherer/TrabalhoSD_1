# MPComm - Multiparty Communication
Very simple demo of multicast communication without coordination. The intent is to demonstrate how things can go wrong as we scale a distributed system (in this case, scaling in the geographical dimension) without taking appropriate measures to coordinate the behavior of its components. Later, this example will serve as the basis to implement coordination protocols, notably for message ordering, as part of course assignments.

## Grupo
| Nome | Matrícula | E-mail |
|---|---|---|
| Carlos André Scherer | 202301429 | carlos.scherer@discente.ufg.br |


## Overall structure
A set of **peer processes** is established and each process multicasts a sequence of messages to all the others at random intervals. Messages are stamped with the ID of the sending process and a local sequence number defined by the sending process. Each peer retransmits a message until every peer acknowledges it, and receivers buffer out-of-order packets so each sender's messages are delivered in FIFO order. Messages from different senders are not globally ordered.

The peer processes run the *peerCommunicatorUDP.py* program, which has two separate threads, one for sending and the other for receiving messages. After starting, a peer processes waits for a signal (from a process that coordinates the experiment) in order to actually start multicasting the sequence of messages. Each peer collects all the received messages (in the order that they were received) and sends the list of messages to the coordinator process, which will compare the order of messages as received by all the peers (as described next).

A separate process runs *comparisonServer.py*, which, besides coordinating the start of the peer processes (by sending the start signal mentioned above), waits for the list of received messages from each peer and compares their order. It reports a metric that indicates the occurrence of different interleavings across peers. UDP delivery is made reliable for the experiment using acknowledgements and retransmissions; FIFO ordering is guaranteed per sender, not across senders.

A second server process, running *GroupMngr.py*, is used for peers to register themselves (notably their IP addresses) as well as to discover the other peers.

In order to actually see the problem of message ordering, it is necessary to introduce variability on message communication latency, such as by running the peer processes on different networks, e.g., running some of the peers in one region of the cloud, whereas the others are run on another region. This illustrates the issue of geographic scalability, when the system works fine when all its components are in the same network, but starts to behave erroneously when its components are spread across the Internet.

## Comunicação cliente-servidor
As interações cliente-servidor usam XML-RPC sobre HTTP/TCP: o servidor de comparação solicita a lista de peers ao gerenciador de grupos e inicia os peers; os peers se registram e consultam a lista por meio do gerenciador; e enviam seus registros de mensagens ao servidor de comparação. O RPC disponibiliza essas ações como operações nomeadas, com parâmetros e valores de retorno estruturados, sem exigir que cada cliente monte e interprete mensagens de socket.

Isso torna o código cliente-servidor mais simples de ler e ampliar, enquanto o XML-RPC cuida do enquadramento das requisições e da serialização dos valores. Por outro lado, impõe o uso de um protocolo RPC e suas regras de serialização, acrescenta o custo de codificação HTTP/XML em comparação com uma mensagem simples enviada por socket e continua sujeito a falhas de rede e chamadas bloqueantes. O RPC não substitui o protocolo de comunicação entre peers: eles continuam se comunicando diretamente por UDP, incluindo a lógica de confirmações, retransmissões e entrega FIFO.

## Setup
- Create one instance (virtual machine in the cloud) to run the two servers, and a number of instances (e.g., 6 in one cloud region, 2 on another) to run the peers.
- Edit *constMP.py* with the correct IP address of the instance where the two servers will run. Tip: allocate a fixed IP address (elastic IP in AWS jargon) to the server instance. Also edit the file to configure the number of peers processes in the experiment.
- On the server instance, run *GroupMngr.py*
- On the peer instances: run *peerCommunicatorUDP.py*
- Back on the server instance: run *comparisonServer.py*
