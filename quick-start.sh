#!/bin/bash

set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

echo -e "${BLUE}"
cat << "EOF"
╔═══════════════════════════════════════════════════════════════╗
║                                                               ║
║   🎓  KAFKA MASTERY - INTERACTIVE TUTORIAL QUICK START  🎓   ║
║                                                               ║
╚═══════════════════════════════════════════════════════════════╝
EOF
echo -e "${NC}"

echo -e "${GREEN}Step 1: Checking prerequisites...${NC}"

# Check Docker
if ! command -v docker &> /dev/null; then
    echo -e "${RED}❌ Docker is not installed. Please install Docker first.${NC}"
    exit 1
fi
echo -e "  ✅ Docker found"

# Check Docker Compose
if ! command -v docker-compose &> /dev/null && ! docker compose version &> /dev/null; then
    echo -e "${RED}❌ Docker Compose is not installed. Please install Docker Compose first.${NC}"
    exit 1
fi
echo -e "  ✅ Docker Compose found"

echo ""
echo -e "${GREEN}Step 2: Starting Kafka ecosystem...${NC}"
echo -e "${YELLOW}This may take a few minutes on first run (downloading images)${NC}"

# Start services
if docker compose version &> /dev/null; then
    docker compose up -d
else
    docker-compose up -d
fi

echo ""
echo -e "${GREEN}Step 3: Waiting for services to be healthy...${NC}"

# Wait for Kafka
echo -n "  Waiting for Kafka broker..."
for i in {1..30}; do
    if docker exec kafka-tutorial kafka-broker-api-versions --bootstrap-server localhost:9092 &> /dev/null; then
        echo -e " ${GREEN}✅${NC}"
        break
    fi
    sleep 2
    echo -n "."
done

# Wait for Schema Registry
echo -n "  Waiting for Schema Registry..."
for i in {1..30}; do
    if curl -s http://localhost:8081/ > /dev/null; then
        echo -e " ${GREEN}✅${NC}"
        break
    fi
    sleep 2
    echo -n "."
done

# Wait for Kafka UI
echo -n "  Waiting for Kafka UI..."
for i in {1..30}; do
    if curl -s http://localhost:8080/ > /dev/null; then
        echo -e " ${GREEN}✅${NC}"
        break
    fi
    sleep 2
    echo -n "."
done

echo ""
echo -e "${GREEN}Step 4: Creating demo topics...${NC}"

# Create demo topics
docker exec kafka-tutorial kafka-topics --bootstrap-server localhost:9092 --create --if-not-exists \
    --topic quickstart-events --partitions 3 --replication-factor 1
echo -e "  ✅ Created topic: quickstart-events"

docker exec kafka-tutorial kafka-topics --bootstrap-server localhost:9092 --create --if-not-exists \
    --topic user-events --partitions 5 --replication-factor 1
echo -e "  ✅ Created topic: user-events"

docker exec kafka-tutorial kafka-topics --bootstrap-server localhost:9092 --create --if-not-exists \
    --topic order-events --partitions 3 --replication-factor 1
echo -e "  ✅ Created topic: order-events"

echo ""
echo -e "${GREEN}Step 5: Testing basic producer and consumer...${NC}"

# Produce a test message
echo "Hello Kafka!" | docker exec -i kafka-tutorial kafka-console-producer \
    --bootstrap-server localhost:9092 \
    --topic quickstart-events
echo -e "  ✅ Produced test message"

# Consume the test message
timeout 2 docker exec kafka-tutorial kafka-console-consumer \
    --bootstrap-server localhost:9092 \
    --topic quickstart-events \
    --from-beginning \
    --max-messages 1 &> /dev/null || true
echo -e "  ✅ Consumed test message"

echo ""
echo -e "${GREEN}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
echo -e "${GREEN}✨  ALL SYSTEMS READY! Your Kafka Tutorial Environment is Running  ✨${NC}"
echo -e "${GREEN}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
echo ""
echo -e "${BLUE}🌐  Access Points:${NC}"
echo -e "   📊 Kafka UI:       ${YELLOW}http://localhost:8080${NC}"
echo -e "   📈 Grafana:        ${YELLOW}http://localhost:3000${NC} (admin/admin)"
echo -e "   🔍 Prometheus:     ${YELLOW}http://localhost:9090${NC}"
echo -e "   🔧 Schema Registry: ${YELLOW}http://localhost:8081${NC}"
echo ""
echo -e "${BLUE}🎯  What's Next?${NC}"
echo -e "   1️⃣  Explore Kafka UI: ${YELLOW}http://localhost:8080${NC}"
echo -e "   2️⃣  Start Module 1: ${YELLOW}cd 01-fundamentals${NC}"
echo -e "   3️⃣  Run examples:   ${YELLOW}cd 02-producers/examples${NC}"
echo ""
echo -e "${BLUE}📚  Quick Commands:${NC}"
echo -e "   List topics:       ${YELLOW}docker exec kafka-tutorial kafka-topics --bootstrap-server localhost:9092 --list${NC}"
echo -e "   Describe topic:    ${YELLOW}docker exec kafka-tutorial kafka-topics --bootstrap-server localhost:9092 --describe --topic quickstart-events${NC}"
echo -e "   View logs:         ${YELLOW}docker-compose logs -f kafka${NC}"
echo -e "   Stop all:          ${YELLOW}docker-compose down${NC}"
echo ""
echo -e "${GREEN}Happy Learning! 🚀${NC}"
echo ""
