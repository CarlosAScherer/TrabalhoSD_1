from xmlrpc.client import ServerProxy
from xmlrpc.server import SimpleXMLRPCServer
import threading

from constMP import *


logCondition = threading.Condition()
peerLogs = {}


def receivePeerLog(peerId, messages):
	if peerId < 0 or peerId >= N:
		raise ValueError('Invalid peer ID')
	with logCondition:
		peerLogs[peerId] = messages
		logCondition.notify_all()
	return 'Log received from peer {}'.format(peerId)


def startRpcServer():
	rpcServer = SimpleXMLRPCServer(
		('0.0.0.0', COMPARISON_RPC_PORT), allow_none=True, logRequests=False
	)
	rpcServer.register_function(receivePeerLog, 'report_log')
	rpcServer.serve_forever()


def callRpc(address, port, method, *args):
	client = ServerProxy('http://{}:{}/'.format(address, port), allow_none=True)
	try:
		return getattr(client, method)(*args)
	finally:
		client.close()


def mainLoop():
	threading.Thread(target=startRpcServer, daemon=True).start()
	while True:
		nMsgs = promptUser()
		peerList = callRpc(GROUPMNGR_ADDR, GROUPMNGR_RPC_PORT, 'get_peers')
		print('List of Peers: ', peerList)
		with logCondition:
			peerLogs.clear()
		startPeers(peerList, nMsgs)
		if nMsgs != 0:
			print('Now, wait for the message logs from the communicating peers...')
			waitForLogsAndCompare(nMsgs)
		else:
			print('Stopping.')
			callRpc(GROUPMNGR_ADDR, GROUPMNGR_RPC_PORT, 'stop')
			break


def promptUser():
	return int(input('Enter the number of messages for each peer to send (0 to terminate)=> '))


def startPeers(peerList, nMsgs):
	for peerNumber, peer in enumerate(peerList):
		response = callRpc(peer, PEER_RPC_PORT, 'initiate', peerNumber, nMsgs)
		print(response)


def waitForLogsAndCompare(nMsgs):
	with logCondition:
		while len(peerLogs) < N:
			logCondition.wait()
		msgs = [peerLogs[peerId] for peerId in range(N)]

	unordered = 0
	for j in range(0, nMsgs - 1):
		firstMsg = msgs[0][j]
		for i in range(1, N - 1):
			if firstMsg != msgs[i][j]:
				unordered += 1
				break

	print('Found ' + str(unordered) + ' unordered message rounds')


if __name__ == '__main__':
	mainLoop()
