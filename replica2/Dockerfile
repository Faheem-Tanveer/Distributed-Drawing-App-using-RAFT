FROM node:18-alpine
WORKDIR /app
COPY package.json .
RUN npm install
CMD ["npx", "nodemon", "--legacy-watch", "index.js"]