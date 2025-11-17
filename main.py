import threading
from queue import LifoQueue
import time
import requests
import queue
import json
from requests.exceptions import ProxyError, ConnectionError, Timeout

lock = threading.Lock()
RATELIMITNUM = 60
COOLDOWN = 65

def writetofile(line: str):
    with open('output\\output.jsonl', 'a') as f:
        f.write(json.dumps(line) + '\n')

def notify(thing: str):
    webhook_url = '{webhook}'
    data = {
        "content": f'{thing}'
    }

    for x in range(6):
        try:
            requests.post(webhook_url, data=json.dumps(data), headers={'Content-Type': 'application/json'})
            return
        except (ConnectionError, Timeout, ProxyError, requests.exceptions.RequestException):
            time.sleep(20)


def createStack(fileName):
    with open(f'{fileName}.txt') as file:
        ids = list()

        stack = LifoQueue()
        
        for line in file:
            line = line.strip()
            ids.append(line)

        for x in reversed(ids):
            stack.put(x)

        
        return stack

def getResponse(user: str, assetid: str, proxy: str):

    proxies = {
        "http": f"http://{proxy}",
        "https": f"http://{proxy}"
    }

    # api endpoint for checking if x user has y asset
    url = f'https://inventory.roblox.com/v1/users/{user}/items/0/{assetid}'


    try:
        response = requests.get(url=url, timeout=15, proxies=proxies)
        return response.json(), response.status_code, response.headers
    except:
        return '', False, ''

    

def worker(user: str, proxy: str, idStack: LifoQueue, resultsQueue: queue):

    while True:

        if idStack.empty():
            return # once all threads have finished calling api for the idStack, return
        
        item = idStack.get()

        response, statusCode, headers = getResponse(user, item, proxy)
        
        
        if statusCode == 200:
            data: dict = response.get('data')
            if data:
                instance_ids = [item.get('instanceId') for item in data]
                resultsQueue.put({item: instance_ids})
        elif statusCode == 400:
            print(f'User is terminated: {user}')
            return
        elif statusCode == 429:
            idStack.put(item)
        elif statusCode == False:
            idStack.put(item)
            continue
        else:
            with lock:
                print(f'{statusCode} | {response} | {headers}')
            idStack.put(item)

        time.sleep(COOLDOWN)


    
def chunkWorkers(user: str, proxy: str, idStack: LifoQueue, resultsQueue: queue):
    '''Creates RATELIMITNUM amount of threads, each thread calls the api

    RATELIMITNUM is at 60 because after 60 requests the proxy gets ratelimited
    Tried checking the response header for the retry-after number but it was
    inconsistent

    After some testing I figured out that if you do more than 60 requests
    before the cooldown you're ratelimit changes, goes anywhere from 60-100 seconds
    so instead the ratelimitnum is just hardcoded 
    '''
    
    threads = []

    # ratelimimtnum is 60, this is because after 60 requests 
    for i in range(RATELIMITNUM):
        t = threading.Thread(target=worker, args=(user, proxy, idStack, resultsQueue))
        t.start()
        threads.append(t)

    for t in threads:
        t.join()
    

def chunkCreator(userStack: LifoQueue, proxyList: list[str]):
    '''Creates chunks of workers in which each chunk is assigned
    its own proxy, this basically maximizes effiency
    by making each proxy hit the ratelimit so that it can start the retry-after time
    as soon as possible
    '''

    while True:
        if userStack.empty():
            return
        
        user = userStack.get()

        idStack = createStack('data\\assetIds')

        # this is just so that each thread has a pool in which they can put their api results into
        resultsQueue = queue.Queue()

        t0 = time.perf_counter()

        while True:
            
            threads = []
            results = {}

            # make a chunkWorkers thread for each proxy in proxyList 
            for i in range(len(proxyList)):
                t = threading.Thread(target=chunkWorkers, args=(user, proxyList[i], idStack, resultsQueue))
                t.start()
                threads.append(t)

            for t in threads:
                t.join()

            # this is so if there's any results for any users, all of them will be in a queue
            # i the just combine the results together to get a one line long result
            while not resultsQueue.empty():
                d: dict = resultsQueue.get()
                for k, v in d.items():
                    if k in results:
                        results[k].extend(v)
                    else:
                        results[k] = list(v)

            with lock:
                writetofile({user: results})

            
            with lock:
                t1 = time.perf_counter()
                notify(f'Completed user: {user} | Results: {len(results)} | Elapsed: {t1 - t0:.6f} s')

            if idStack.empty():
                break
    

def main():
    userStack = createStack('data\\userIds')

    proxyList = []

    with open('data\\proxies.txt') as file:
        for line in file:
            if line:
                line = line.strip()
                proxyList.append(line)

    chunkCreator(userStack, proxyList)

if __name__ == '__main__':
    main()
