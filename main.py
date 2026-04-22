import asyncio
import base64
import json
import websockets
import os
from dotenv import load_dotenv
from twilio.rest import Client
from pharmacy_functions import FUNCTION_MAP

load_dotenv()


def sts_connect():
    api_key = os.getenv('DEEPGRAM_API_KEY')
    if not api_key:
        raise Exception("Deepgram api key is not found")
    
    sts_ws = websockets.connect(
        "wss://agent.deepgram.com/v1/agent/converse",
        subprotocols=['token', api_key]
    )
    return sts_ws


def load_config():
    with open("config.json", 'r') as f:
        return json.load(f)


async def handle_barge_in(decoded, twilio_ws, streamsid):
    if decoded['type'] == 'UserStartedSpeaking':
        clear_message = {
            "event": "clear",
            "streamSid": streamsid
        }
        await twilio_ws.send(json.dumps(clear_message))

def execute_function_call(func_name, arguments):
    if func_name in FUNCTION_MAP:
        result = FUNCTION_MAP[func_name](**arguments)
        print(f"Function call results: {result}")
    else:
        print(result)
        result = {"error": f"Unknown function: {func_name}"}
    
    return result


def create_function_call_response(func_id, func_name, result):
    return {
        "type": 'FunctionCallResponse',
        "id": func_id,
        "name": func_name,
        "content": json.dumps(result)
    }


async def handle_function_call_request(decoded, sts_ws):
    try:
        for function_call in decoded['functions']:
            func_name = function_call['name']
            func_id = function_call['id']
            
            arguments = json.loads(function_call['arguments'])
            print(f"Function call {func_name} id: {func_id}, arguments: {arguments}")
            
            result = execute_function_call(func_name, arguments)
            
            function_result = create_function_call_response(func_id, func_name, result)
            await sts_ws.send(json.dumps(function_result))
            
            print(f"Sent function result: {function_result}")
            
    except Exception as e:
        print(f"Error calling function: {e}")
        error_result = create_function_call_response(
            func_id if "func_id" in locals() else "unknown",
            func_name if "func_name" in locals() else "unknown",
            {
                "error": f"Function call failed with {str(e)}"
            }
        )
        await sts_ws.send(json.dumps(error_result))
        print(f"Sent function result: {function_result}")


async def handle_text_message(decoded, twilio_ws, sts_ws, streamsid):
    await handle_barge_in(decoded, twilio_ws, streamsid)
    
    
    if decoded['type'] == 'FunctionCallRequest':
        await handle_function_call_request(decoded, sts_ws)
    # TODO: handle function calling


async def sts_sender(sts_ws, audio_queue):
    print("Sts sender started")
    while True:
        print("while loop in sts_sender ran")
        # as soon as we have something in the audio queue, send it to deepgram
        chunk = await audio_queue.get()
        await sts_ws.send(chunk)


# receiving messages from deepgram
async def sts_receiver(sts_ws, twilio_ws, streamsid_queue):
    print('sts_receiver started')
    streamsid = await streamsid_queue.get()
    
    async for message in sts_ws:
        # deepgram could be sending us string or bytes
        if type(message) is str:
            print(f"Received a text message {message}")
            decoded = json.loads(message)
            await handle_text_message(decoded, twilio_ws, sts_ws, streamsid)
            continue
        
        
        # this is bytes coming from deepgram
        raw_mulaw = message
        
        # create a message to send to twilio
        media_message= {
            "event": "media",
            "streamSid": streamsid,
            "media": {
                "payload": base64.b64encode(raw_mulaw).decode("ascii") #the payload is encoded audio data
            }
        }
        await twilio_ws.send(json.dumps(media_message))

async def twilio_receiver(twilio_ws, audio_queue, streamsid_queue):
    BUFFER_SIZE = 20 * 160
    inbuffer = bytearray(b"")
    
    async for message in twilio_ws:
        print('received from twilio', message)
        try:
            data = json.loads(message)
            event = data['event']
            
            if event == 'start':
                print('get our streams id')
                start = data['start']
                streamsid = start['streamSid']
                
                print(f"Adding stream id {streamsid} to the queue")
                
                streamsid_queue.put_nowait(streamsid)
            elif event == 'connected':
                continue
            elif event == 'media':
                media = data['media']
                chunk = base64.b64decode(media['payload'])
                if media['track'] == 'inbound':
                    inbuffer.extend(chunk)
            elif event == "stop":
                break
            
            while len(inbuffer) >= BUFFER_SIZE:
                chunk = inbuffer[:BUFFER_SIZE]
                audio_queue.put_nowait(chunk)
                inbuffer = inbuffer[BUFFER_SIZE:]
                 
        except Exception as e:
            print(e)
            break

async def twilio_handler(twilio_ws):
    print('Running twilio handler')
    audio_queue = asyncio.Queue()
    streamsid_queue = asyncio.Queue()
    
    async with sts_connect() as sts_ws:
        config_message = load_config()
        await sts_ws.send(json.dumps(config_message))
        
        
        # This code runs three async functions concurrently (at the same time) and waits for them to complete. 
        await asyncio.wait(
            [
                asyncio.ensure_future(sts_sender(sts_ws, audio_queue)),
                asyncio.ensure_future(sts_receiver(sts_ws, twilio_ws, streamsid_queue)),
                asyncio.ensure_future(twilio_receiver(twilio_ws, audio_queue, streamsid_queue))
            ]
        )
        await twilio_ws.close()


# Example usage functions

async def main():
    await websockets.serve(twilio_handler, 'localhost', 8000) #Listens on localhost (127.0.0.1) on port 5000 and Uses twilio_handler as the callback function to handle incoming WebSocket connections

    print("Started server, all hail the king.")
    
    await asyncio.Future()
    
if __name__ == "__main__":
    asyncio.run(main())
    
