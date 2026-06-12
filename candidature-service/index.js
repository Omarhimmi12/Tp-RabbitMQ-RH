const express = require('express');
const axios = require('axios');
const amqp = require('amqplib');
const { MongoClient } = require('mongodb');

const app = express();
app.use(express.json());

const MONGO_URL = process.env.MONGO_URL || 'mongodb://127.0.0.1:27017';
const OFFRE_SERVICE = process.env.OFFRE_SERVICE_URL || 'http://localhost:3001';
const RABBITMQ_URL = process.env.RABBITMQ_URL || 'amqp://localhost';

const client = new MongoClient(MONGO_URL);

let db;
let channel;

async function connecterRabbitMQ() {
  try {
    const connection = await amqp.connect(RABBITMQ_URL);

    channel = await connection.createChannel();

    await channel.assertQueue('nouvelle_candidature', {durable: true});
    console.log('candidature-service connecte a RabbitMQ');
  } catch (err) {
    console.log('RabbitMQ pas pret, retry dans 5s...');
    setTimeout(connecterRabbitMQ, 5000);
  }
}

function envoyerMessage(nomFile, data) {
  channel.sendToQueue(
    nomFile,
    Buffer.from(JSON.stringify(data)),
    { persistent: true }
  );

  console.log(`[RABBITMQ] Message envoye dans ${nomFile} :`, data);
}

async function demarrer() {
  await client.connect();

  db = client.db('rh_candidatures');

  console.log('candidature-service connecte a MongoDB');

  await connecterRabbitMQ();

  app.get('/candidatures', async (req, res) => {
    try {
      const candidatures = await db.collection('candidatures').find({}).toArray()
      res.status(200).json(candidatures);
    } catch (err) {
      res.status(500).json({ message: err.message });
    }
  });

  app.get('/candidatures/:id', async (req, res) => {
    try {
      const id = parseInt(req.params.id);
      const candidature = await db.collection('candidatures').findOne({ id });
      if (!candidature) {
        return res.status(404).json({message: 'Candidature non trouvee',});
      }

      res.status(200).json(candidature);
    } catch (err) {
      res.status(500).json({ message: err.message });
    }
  });

  app.get('/candidatures/offre/:idOffre', async (req, res) => {
    try {
      const idOffre = parseInt(req.params.idOffre);
      const candidatures = await db.collection('candidatures').find({ idOffre }).toArray();
      res.status(200).json(candidatures);
    } catch (err) {
      res.status(500).json({ message: err.message });
    }
  });

  app.post('/candidatures', async (req, res) => {
    try {
      const { idOffre, nomCandidat, email, cv } = req.body;

      const offreRes = await axios.get(`${OFFRE_SERVICE}/offres/${idOffre}`);
      const offre = offreRes.data;

      if (offre.statut !== 'ouverte') {
        return res.status(400).json({message: 'Offre fermee'});
      }

      const tous = await db.collection('candidatures').find({}).toArray();

      const candidature = {
        id: tous.length > 0 ? Math.max(...tous.map((c) => c.id)) + 1 : 1,
        idOffre,
        titreOffre: offre.titre,
        nomCandidat,
        email,
        cv,
        datePostulation: new Date().toISOString(),
      };

      await db.collection('candidatures').insertOne(candidature);

      envoyerMessage('nouvelle_candidature', {
        idOffre,
        nomCandidat,
        email,
        action: 'NOUVELLE_CANDIDATURE',
      });

      res.status(201).json({message: 'Candidature enregistree avec succes', candidature});
    } catch (err) {
      if (err.response?.status === 404) {
        return res.status(404).json({ message: 'Offre non trouvee'});
      }

      res.status(500).json({ message: err.message});
    }
  });

  app.listen(3002, () => {
    console.log('candidature-service demarre sur le port 3002');
  });
}

demarrer();