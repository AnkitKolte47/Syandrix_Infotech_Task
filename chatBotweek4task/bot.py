import streamlit as st
import google.generativeai as genai
import os
from dotenv import load_dotenv


load_dotenv()


st.set_page_config(page_title="My Chat Bot")
st.title("My Chat Bot ")


api_key = os.getenv("Gemini_api_key")


if api_key:
    
    genai.configure(api_key=api_key)
    
    
    model = genai.GenerativeModel('gemini-2.5-flash')

    
    if "chat_session" not in st.session_state:
        st.session_state.chat_session = model.start_chat(history=[])

    
    for message in st.session_state.chat_session.history:
        role = "assistant" if message.role == "model" else "user"
        with st.chat_message(role):
            st.markdown(message.parts[0].text)

    
    user_input = st.chat_input("Type your message here...")

    
    if user_input:
       
        st.chat_message("user").markdown(user_input)

        
        try:
            response = st.session_state.chat_session.send_message(user_input)
            
            with st.chat_message("assistant"):
                st.markdown(response.text)
                
        except Exception as e:
            st.error(f"An error occurred with the API: {e}")
else:
    
    st.error(" API Key not found! Please make sure you have a .env file with GEMINI_API_KEY set.")