from socket import *
from xmlrpc.client import ServerProxy
from xmlrpc.server import SimpleXMLRPCServer
from queue import Queue
from constMP import *
import threading
import random
import time
import pickle
from requests import get

PEERS = []
RETRANSMIT_INTERVAL = 0.5
protocolCondition = threading.Condition()
readyPeers = set()
readyAcks = set()
acknowledgedBySequence = {}
outgoingComplete = threading.Event()
startRequests = Queue()

# UDP socket for both sending and receiving messages and acknowledgements.
recvSocket = socket(AF_INET, SOCK_DGRAM)
# Allow immediate reuse of the port after closing
recvSocket.setsockopt(SOL_SOCKET, SO_REUSEADDR, 1)
recvSocket.bind(('0.0.0.0', PEER_UDP_PORT))


def get_public_ip():
  ipAddr = get('https://api.ipify.org').content.decode('utf8')
  print('My public IP address is: {}'.format(ipAddr))
  return ipAddr

# Function to register this peer with the group manager
def registerWithGroupManager():
  ipAddr = get_public_ip()
  print('Connecting to group manager: ', (GROUPMNGR_ADDR, GROUPMNGR_RPC_PORT))
  client = ServerProxy(
    'http://{}:{}/'.format(GROUPMNGR_ADDR, GROUPMNGR_RPC_PORT), allow_none=True
  )
  try:
    print('Registering with group manager: ', ipAddr, PEER_UDP_PORT)
    client.register_peer(ipAddr, PEER_UDP_PORT)
  finally:
    client.close()

def getListOfPeers():
  print('Connecting to group manager: ', (GROUPMNGR_ADDR, GROUPMNGR_RPC_PORT))
  client = ServerProxy(
    'http://{}:{}/'.format(GROUPMNGR_ADDR, GROUPMNGR_RPC_PORT), allow_none=True
  )
  try:
    print('Getting list of peers from group manager')
    peers = client.get_peers()
    print('Got list of peers: ', peers)
    return peers
  finally:
    client.close()

class MsgHandler(threading.Thread):
  def __init__(self, sock):
    threading.Thread.__init__(self)
    self.sock = sock

  def run(self):
    print('Handler is ready. Waiting for the handshakes...')

    logList = []

    expectedSequence = {peerId: 0 for peerId in range(N)}
    reorderBuffer = {peerId: {} for peerId in range(N)}
    finishedPeers = set()

    while len(finishedPeers) < N or not outgoingComplete.is_set():
      try:
        msgPack, addr = self.sock.recvfrom(2048)
      except timeout:
        continue

      msg = pickle.loads(msgPack)
      if msg[0] == 'READY':
        senderId = msg[1]
        with protocolCondition:
          readyPeers.add(senderId)
          protocolCondition.notify_all()
        self.sock.sendto(pickle.dumps(('READY_ACK', myself, senderId)), addr)
        if len(readyPeers) == N:
          print('Secondary Thread: Received all handshakes.')
      elif msg[0] == 'READY_ACK':
        if msg[2] == myself:
          with protocolCondition:
            readyAcks.add(msg[1])
            protocolCondition.notify_all()
      elif msg[0] == 'ACK':
        if msg[2] == myself:
          with protocolCondition:
            if msg[3] in acknowledgedBySequence:
              acknowledgedBySequence[msg[3]].add(msg[1])
              protocolCondition.notify_all()
      elif msg[0] in ('DATA', 'END'):
        _, senderId, sequence = msg
        self.sock.sendto(pickle.dumps(('ACK', myself, senderId, sequence)), addr)

        if senderId in finishedPeers or sequence < expectedSequence[senderId]:
          continue

        reorderBuffer[senderId][sequence] = msg[0]
        while expectedSequence[senderId] in reorderBuffer[senderId]:
          kind = reorderBuffer[senderId].pop(expectedSequence[senderId])
          if kind == 'DATA':
            delivered = (senderId, expectedSequence[senderId])
            print('Message ' + str(delivered[1]) + ' from process ' + str(senderId))
            logList.append(delivered)
          else:
            finishedPeers.add(senderId)
          expectedSequence[senderId] += 1

    # Write log file
    with open('logfile'+str(myself)+'.log', 'w') as logFile:
      logFile.write(str(logList))
    
    # Send the list of messages to the comparison server over RPC.
    print('Sending the list of messages to the server for comparison...')
    client = ServerProxy(
      'http://{}:{}/'.format(SERVER_ADDR, COMPARISON_RPC_PORT), allow_none=True
    )
    try:
      client.report_log(myself, logList)
    finally:
      client.close()
    
    exit(0)

def sendReliably(frame, sequence, peerAddresses):
  peerIds = set(peerAddresses)
  with protocolCondition:
    acknowledgedBySequence[sequence] = set()

  while True:
    with protocolCondition:
      pendingPeers = peerIds - acknowledgedBySequence[sequence]
      if not pendingPeers:
        del acknowledgedBySequence[sequence]
        return

    msgPack = pickle.dumps(frame)
    for peerId in pendingPeers:
      recvSocket.sendto(msgPack, peerAddresses[peerId])

    with protocolCondition:
      protocolCondition.wait(RETRANSMIT_INTERVAL)

def initiatePeer(peerId, nMsgs):
  startRequests.put((peerId, nMsgs))
  return 'Peer process {} started.'.format(peerId)


def main():
  global myself
  rpcServer = SimpleXMLRPCServer(
    ('0.0.0.0', PEER_RPC_PORT), allow_none=True, logRequests=False
  )
  rpcServer.register_function(initiatePeer, 'initiate')
  threading.Thread(target=rpcServer.serve_forever, daemon=True).start()
  registerWithGroupManager()

  while True:
    print('Waiting for signal to start...')
    myself, nMsgs = startRequests.get()
    print('I am up, and my ID is: ', str(myself))

    if nMsgs == 0:
      print('Terminating.')
      rpcServer.shutdown()
      break

    # Create receiving message handler
    with protocolCondition:
      readyPeers.clear()
      readyAcks.clear()
      acknowledgedBySequence.clear()
    outgoingComplete.clear()
    recvSocket.settimeout(RETRANSMIT_INTERVAL)
    msgHandler = MsgHandler(recvSocket)
    msgHandler.start()
    print('Handler started')

    PEERS = getListOfPeers()
    peerAddresses = {
      peerId: (address, PEER_UDP_PORT) for peerId, address in enumerate(PEERS)
    }

    # Retry readiness signals until every peer confirms receipt.
    while True:
      with protocolCondition:
        pendingPeers = set(peerAddresses) - readyAcks
        if not pendingPeers:
          break
      for peerId in pendingPeers:
        print('Sending handshake to ', peerAddresses[peerId][0])
        recvSocket.sendto(pickle.dumps(('READY', myself)), peerAddresses[peerId])
      with protocolCondition:
        protocolCondition.wait(RETRANSMIT_INTERVAL)

    print('Main Thread: All peers acknowledged the handshake.')

    # Send a sequence of data messages to all other processes
    for msgNumber in range(0, nMsgs):
      time.sleep(random.randrange(10, 100) / 1000)
      sendReliably(('DATA', myself, msgNumber), msgNumber, peerAddresses)
      print('Sent message ' + str(msgNumber) + ' to all peers')

    # The end marker is sequenced and acknowledged like a regular message.
    sendReliably(('END', myself, nMsgs), nMsgs, peerAddresses)
    outgoingComplete.set()


if __name__ == '__main__':
  main()
