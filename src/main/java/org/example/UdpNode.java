package org.example;

// Importiert alle Netzwerkklassen, die wir für UDP brauchen:
// DatagramSocket, DatagramPacket, InetAddress usw.
import java.net.*;

// Wird genutzt, um Strings sauber in Bytes und Bytes wieder in Strings umzuwandeln.
import java.nio.charset.StandardCharsets;

// ConcurrentHashMap erlaubt gleichzeitigen Zugriff aus mehreren Threads,
// ohne dass wir selbst auf Synchronisation achten müssen.
// Das brauchen wir, weil Receiver-Thread und Cleanup-Thread beide
// auf die Peer-Liste zugreifen.
import java.util.concurrent.ConcurrentHashMap;

// Datenstrukturen und Konsoleneingabe.
import java.util.Map;
import java.util.Scanner;

import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

public class UdpNode {

    /*
     * BROADCAST_PORT ist der gemeinsam vereinbarte Port,
     * auf dem alle Knoten im Netz auf Discovery-Nachrichten lauschen.
     *
     * Wichtig: Dieser Port muss bei ALLEN Teilnehmern gleich sein.
     * Er wird nur für HELLO- und HEARTBEAT-Pakete genutzt,
     * nicht für normale Chatnachrichten.
     *
     * 9000 ist hier eine freie Wahl, solange der Port nicht
     * von einem anderen Dienst belegt ist.
     */
    static final int BROADCAST_PORT = 9000;

    static final boolean ENABLE_BROADCAST_DISCOVERY = false;

    static final int DEFAULT_CHAT_TTL = 5;

    /*
     * HEARTBEAT_INTERVAL_MS ist der Abstand in Millisekunden,
     * in dem jeder Knoten ein Lebenszeichen ins Netz schickt.
     *
     * 5000 = alle 5 Sekunden.
     */
    static final int HEARTBEAT_INTERVAL_MS = 5000;

    /*
     * PEER_TIMEOUT_MS ist die Zeit in Millisekunden,
     * nach der ein Peer als offline gilt,
     * wenn kein Heartbeat von ihm empfangen wurde.
     *
     * 15000 = 15 Sekunden.
     * Das entspricht 3 verpassten Heartbeats.
     */
    static final int PEER_TIMEOUT_MS = 15000;

    /*
     * Peer beschreibt einen bekannten Kommunikationsteilnehmer.
     *
     * Jeder Peer hat:
     * - einen Namen, z. B. "alice"
     * - eine IP-Adresse, z. B. "192.168.1.5"
     * - einen Port, z. B. 9001
     *
     * Im Gegensatz zur alten Version werden Peers nicht mehr
     * aus einer Datei geladen, sondern dynamisch beim Empfang
     * von HELLO-Nachrichten eingetragen.
     */
    static class Peer {
        String name;
        InetAddress address;
        int port;

        /*
         * Konstruktor für einen Peer.
         *
         * name = Teilnehmername
         * ip   = IP-Adresse als String, z. B. "192.168.1.5"
         * port = UDP-Port des Peers
         *
         * InetAddress.getByName(ip) wandelt den IP-String
         * in ein Java-Netzwerkadressobjekt um.
         */
        Peer(String name, String ip, int port) throws Exception {
            this.name = name;
            this.address = InetAddress.getByName(ip);
            this.port = port;
        }

        /*
         * Gibt den Peer lesbar als Text aus.
         * Wird z. B. beim Befehl "peers" verwendet.
         */
        @Override
        public String toString() {
            return name + " -> " + address.getHostAddress() + ":" + port;
        }
    }

    /*
     * Startpunkt des Programms.
     *
     * Erwartet genau zwei Argumente:
     * java org.example.UdpNode alice 9001
     *
     * args[0] ist dann "alice".
     * args[1] ist dann "9001".
     *
     * Der eigene Port wird jetzt als Argument übergeben,
     * weil er nicht mehr aus einer CSV-Datei gelesen wird.
     * Jeder Teilnehmer wählt seinen Port selbst.
     */
    public static void main(String[] args) throws Exception {

        // Prüft, ob mindestens Name und Port übergeben wurden.
        if (args.length < 2) {
            System.out.println("Benutzung: java org.example.UdpNode <name> <port> [neighborName@ip:port]...");
            System.out.println("Beispiel:  java org.example.UdpNode alice 9001 bob@127.0.0.1:9002");
            return;
        }

        // Eigener Name des gestarteten Nodes.
        // Beispiel: "alice"
        String ownName = args[0];

        /*
         * Eigener Port, auf dem dieser Knoten auf Unicast-Nachrichten lauscht.
         *
         * Integer.parseInt wandelt den String "9001" in die Zahl 9001 um.
         */
        int ownPort = Integer.parseInt(args[1]);

        /*
         * Ermittelt die eigene IP-Adresse automatisch.
         *
         * InetAddress.getLocalHost() gibt das eigene Gerät zurück.
         * getHostAddress() wandelt das in einen lesbaren IP-String um,
         * z. B. "192.168.1.42".
         *
         * Diese IP wird in HELLO-Paketen mitgeschickt,
         * damit andere Knoten wissen, wohin sie antworten sollen.
         */
        String ownIP = InetAddress.getLocalHost().getHostAddress();

        /*
         * peers speichert alle bekannten Teilnehmer.
         *
         * Schlüssel: Teilnehmername, z. B. "bob"
         * Wert:      Peer-Objekt mit IP und Port
         *
         * ConcurrentHashMap statt HashMap, weil mehrere Threads
         * gleichzeitig lesen und schreiben:
         * - Receiver-Thread trägt neue Peers ein
         * - Cleanup-Thread entfernt abgelaufene Peers
         * - Hauptthread liest beim "peers"-Befehl
         */
        Map<String, Peer> peers = new ConcurrentHashMap<>();

        /*
         * lastSeen speichert, wann von einem Peer zuletzt
         * ein Lebenszeichen (HELLO oder HEARTBEAT) empfangen wurde.
         *
         * Schlüssel: Teilnehmername, z. B. "bob"
         * Wert:      Zeitstempel in Millisekunden (System.currentTimeMillis())
         *
         * Anhand dieses Werts entscheidet der Cleanup-Thread,
         * ob ein Peer als offline gilt.
         */
        Map<String, Long> lastSeen = new ConcurrentHashMap<>();

        for (int i = 2; i < args.length; i++) {
            Peer neighbor = parsePeer(args[i]);
            if (neighbor.name.equals(ownName)) {
                System.out.println("Eigener Node wird nicht als Nachbar eingetragen: " + args[i]);
                continue;
            }
            peers.put(neighbor.name, neighbor);
            lastSeen.put(neighbor.name, System.currentTimeMillis());
        }

        /*
         * Öffnet den eigenen UDP-Socket auf dem angegebenen Port.
         *
         * Dieser Socket wird für zwei Dinge genutzt:
         * 1. Empfangen von Unicast-Nachrichten (CHAT, direkte HELLOs)
         * 2. Senden aller ausgehenden Pakete (Broadcast und Unicast)
         *
         * setBroadcast(true) ist notwendig, damit der Socket
         * Pakete an 255.255.255.255 senden darf.
         * Ohne diese Einstellung würde das Betriebssystem
         * das Senden verweigern.
         */
        DatagramSocket socket = new DatagramSocket(ownPort);
        socket.setBroadcast(true);


        /*
         * Speichert alle Nachrichten-IDs, dieser Node bereits gesehen hat
         */
        Set<String> seenMessages = ConcurrentHashMap.newKeySet();

        System.out.println("UDP-Node '" + ownName + "' gestartet.");
        System.out.println("Eigene IP: " + ownIP + ", Port: " + ownPort);
        System.out.println("Tippe 'help' für Befehle.");

        /*
         * Beim Start schickt dieser Knoten sofort ein HELLO-Paket
         * als Broadcast an alle Geräte im lokalen Netz.
         *
         * Protokollformat des HELLO-Pakets:
         * HELLO|name|ip|port
         *
         * Beispiel:
         * HELLO|alice|192.168.1.42|9001
         *
         * Die Zieladresse 255.255.255.255 ist die lokale Broadcast-Adresse.
         * Das Betriebssystem leitet das Paket automatisch an alle Geräte
         * im selben Subnetz weiter.
         * Kein Teilnehmer muss vorher bekannt sein.
         */
        if (ENABLE_BROADCAST_DISCOVERY) {
            String helloMsg = "HELLO|" + ownName + "|" + ownIP + "|" + ownPort;
            byte[] helloData = helloMsg.getBytes(StandardCharsets.UTF_8);
            DatagramPacket helloPacket = new DatagramPacket(
                    helloData,
                    helloData.length,
                    InetAddress.getByName("255.255.255.255"),
                    BROADCAST_PORT
            );
            socket.send(helloPacket);
            System.out.println("Broadcast gesendet: " + helloMsg);
        } else {
            System.out.println("Broadcast-Discovery ist deaktiviert. Direkte Nachbarn kommen aus den Startargumenten.");
            printPeers(peers);
        }

        /*
         * Empfangs-Thread für Unicast-Nachrichten.
         *
         * Dieser Thread läuft dauerhaft parallel zum Hauptprogramm.
         * Er wartet auf eingehende UDP-Pakete auf dem eigenen Port.
         *
         * Hier landen:
         * - CHAT-Nachrichten direkt an diesen Knoten
         * - HELLO-Antworten von anderen Knoten (Unicast-Rückgrüße)
         *
         * Warum ein eigener Thread?
         * Damit das Programm gleichzeitig:
         * - Nachrichten empfangen
         * - Benutzereingaben lesen und senden
         * kann.
         */
        Thread receiver = new Thread(() -> {

            // Speicherbereich für empfangene UDP-Daten.
            // Maximal 2048 Byte pro empfangenem Paket.
            byte[] buffer = new byte[2048];

            // Endlosschleife: Der Node soll dauerhaft empfangen können.
            while (true) {
                try {
                    /*
                     * Erstellt ein leeres DatagramPacket zum Empfangen.
                     * Eingehende Daten werden in den buffer geschrieben.
                     */
                    DatagramPacket packet = new DatagramPacket(buffer, buffer.length);

                    /*
                     * Wartet blockierend auf ein UDP-Paket.
                     *
                     * "Blockierend" bedeutet:
                     * Dieser Thread bleibt hier stehen,
                     * bis ein Paket empfangen wurde.
                     */
                    socket.receive(packet);

                    /*
                     * Wandelt die empfangenen Bytes in einen String um.
                     */
                    String message = new String(
                            packet.getData(),
                            0,
                            packet.getLength(),
                            StandardCharsets.UTF_8
                    );

                    /*
                     * Übergibt die empfangene Nachricht zur Verarbeitung.
                     */
                    handleIncomingMessage(
                            message, ownName, ownIP, ownPort,
                            packet, peers, lastSeen, seenMessages, socket
                    );

                    System.out.print("> ");

                } catch (SocketException e) {
                    if (socket.isClosed()) {
                        System.out.println("\nEmpfangs-Thread beendet.");
                        break;
                    }
                    e.printStackTrace();
                } catch (Exception e) {
                    e.printStackTrace();
                }
            }
        });
        receiver.start();

        /*
         * Broadcast-Empfänger-Thread auf Port 9000.
         *
         * Dieser Thread lauscht ausschließlich auf dem gemeinsamen
         * BROADCAST_PORT (9000) auf Discovery-Pakete (HELLO, HEARTBEAT).
         *
         * Warum ein eigener Socket auf Port 9000?
         * Der Unicast-Socket oben lauscht nur auf dem eigenen Port (z. B. 9001).
         * Broadcasts landen aber bei ALLEN Geräten auf Port 9000.
         * Ohne diesen zweiten Socket würden wir keine Broadcasts empfangen.
         *
         * setDaemon(true) bedeutet:
         * Dieser Thread wird automatisch beendet, wenn das Hauptprogramm endet.
         * Wir müssen ihn nicht explizit stoppen.
         */
        if (ENABLE_BROADCAST_DISCOVERY) {
            Thread broadcastReceiver = new Thread(() -> {
                try {

                /*
                 * Öffnet einen zweiten Socket, der auf dem Broadcast-Port lauscht.
                 *
                 * Dieser Socket wird nur zum Empfangen genutzt.
                 * Gesendet wird immer über den Haupt-Socket oben.
                 */
                    DatagramSocket bcastSocket = new DatagramSocket(null); // noch nicht binden
                    bcastSocket.setReuseAddress(true);                     // mehrere Prozesse erlauben
                    bcastSocket.bind(new InetSocketAddress(BROADCAST_PORT));

                    byte[] buffer = new byte[2048];

                    while (true) {
                        DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
                        bcastSocket.receive(packet);

                        String message = new String(
                                packet.getData(),
                                0,
                                packet.getLength(),
                                StandardCharsets.UTF_8
                        );

                        handleIncomingMessage(
                                message, ownName, ownIP, ownPort,
                                packet, peers, lastSeen, seenMessages, socket
                        );

                        //System.out.print("> ");
                    }

                } catch (Exception e) {
                    e.printStackTrace();
                }
            });
            broadcastReceiver.setDaemon(true);
            broadcastReceiver.start();
        }

        /*
         * Heartbeat-Thread.
         *
         * Dieser Thread sendet alle HEARTBEAT_INTERVAL_MS Millisekunden
         * ein HEARTBEAT-Paket als Broadcast ins Netz.
         *
         * Protokollformat:
         * HEARTBEAT|name|ip|port
         *
         * Beispiel:
         * HEARTBEAT|alice|192.168.1.42|9001
         *
         * Warum ein Heartbeat?
         * Andere Knoten sehen so, dass dieser Knoten noch aktiv ist.
         * Bleibt der Heartbeat aus, gilt der Knoten nach PEER_TIMEOUT_MS
         * als offline und wird aus der Peer-Liste entfernt.
         */
        if (ENABLE_BROADCAST_DISCOVERY) {
            Thread heartbeat = new Thread(() -> {
                String heartbeatMsg = "HEARTBEAT|" + ownName + "|" + ownIP + "|" + ownPort;

                while (true) {
                    try {
                        byte[] data = heartbeatMsg.getBytes(StandardCharsets.UTF_8);
                        DatagramPacket packet = new DatagramPacket(
                                data,
                                data.length,
                                InetAddress.getByName("255.255.255.255"),
                                BROADCAST_PORT
                        );
                        socket.send(packet);

                    /*
                     * Thread.sleep pausiert diesen Thread für die angegebene Zeit.
                     * Das Hauptprogramm und andere Threads laufen währenddessen weiter.
                     */
                        Thread.sleep(HEARTBEAT_INTERVAL_MS);

                    } catch (InterruptedException e) {
                        // Wenn der Thread unterbrochen wurde, beenden wir die Schleife.
                        break;
                    } catch (Exception e) {
                        e.printStackTrace();
                    }
                }
            });
            heartbeat.setDaemon(true);
            heartbeat.start();
        }

        /*
         * Cleanup-Thread.
         *
         * Dieser Thread prüft alle 5 Sekunden, ob Peers
         * seit mehr als PEER_TIMEOUT_MS kein Lebenszeichen geschickt haben.
         * Solche Peers werden als offline betrachtet und aus der Peer-Liste entfernt.
         *
         * Das simuliert, was passiert, wenn ein Knoten abstürzt
         * oder das Netzwerk trennt: Er kann kein BYE mehr schicken,
         * aber sein Ausbleiben wird trotzdem erkannt.
         */
        if (ENABLE_BROADCAST_DISCOVERY) {
            Thread cleanup = new Thread(() -> {
                while (true) {
                    try {
                        Thread.sleep(5000);

                        long now = System.currentTimeMillis();

                    /*
                     * removeIf durchläuft alle Einträge in lastSeen.
                     * Für jeden Eintrag, bei dem der Zeitstempel
                     * mehr als PEER_TIMEOUT_MS in der Vergangenheit liegt,
                     * wird der Peer aus beiden Maps entfernt.
                     *
                     * now - e.getValue() ergibt, wie viele Millisekunden
                     * seit dem letzten Lebenszeichen vergangen sind.
                     */
                        lastSeen.entrySet().removeIf(entry -> {
                            if (now - entry.getValue() > PEER_TIMEOUT_MS) {
                                peers.remove(entry.getKey());
                                System.out.println(
                                        "\n[Timeout] Peer offline (kein Heartbeat): "
                                                + entry.getKey()
                                );
                                System.out.print("> ");
                                return true; // true = Eintrag wird entfernt
                            }
                            return false; // false = Eintrag bleibt
                        });

                    } catch (InterruptedException e) {
                        break;
                    }
                }
            });
            cleanup.setDaemon(true);
            cleanup.start();
        }

        /*
         * Scanner liest Benutzereingaben aus der Konsole.
         *
         * Beispiel:
         * help
         * peers
         * send bob Hallo Bob
         * exit
         */
        Scanner scanner = new Scanner(System.in);

        /*
         * Hauptschleife für Benutzereingaben.
         *
         * Dieser Teil läuft im Hauptthread, parallel zu allen anderen Threads.
         */
        while (true) {
            System.out.print("> ");
            String input = scanner.nextLine();

            /*
             * help-Befehl:
             * Gibt alle verfügbaren Befehle aus.
             */
            if (input.equals("help")) {
                printHelp();
                continue;
            }

            /*
             * peers-Befehl:
             * Gibt alle aktuell bekannten Teilnehmer aus.
             *
             * Im Unterschied zur alten Version ist diese Liste dynamisch:
             * Sie wächst, wenn neue Knoten dem Netz beitreten,
             * und schrumpft, wenn Knoten offline gehen.
             */
            if (input.equals("peers")) {
                printPeers(peers);
                continue;
            }

            /*
             * exit-Befehl:
             * Beendet den Node sauber.
             */
            if (input.equals("exit")) {
                System.out.println("Node wird beendet.");

                /*
                 * Vor dem Beenden schickt dieser Knoten ein BYE-Broadcast,
                 * damit alle anderen Peers ihn sofort aus ihrer Liste entfernen
                 * können, ohne auf den Timeout warten zu müssen.
                 *
                 * Protokollformat:
                 * BYE|name|ip|port
                 */
                try {
                    String byeMsg = "BYE|" + ownName + "|" + ownIP + "|" + ownPort;
                    if (ENABLE_BROADCAST_DISCOVERY) {
                        byte[] byeData = byeMsg.getBytes(StandardCharsets.UTF_8);
                        DatagramPacket byePacket = new DatagramPacket(
                                byeData,
                                byeData.length,
                                InetAddress.getByName("255.255.255.255"),
                                BROADCAST_PORT
                        );
                        socket.send(byePacket);
                    } else {
                        for (Peer peer : peers.values()) {
                            sendRaw(socket, peer, byeMsg);
                        }
                    }
                } catch (Exception ignored) {}

                socket.close();
                break;
            }

            /*
             * send-Befehl:
             *
             * Erwartetes Format:
             * send <zielname> <nachricht>
             *
             * Beispiel:
             * send bob Hallo Bob
             */
            if (input.startsWith("send ")) {

                /*
                 * Zerlegt die Eingabe in maximal 3 Teile:
                 *
                 * parts[0] = "send"
                 * parts[1] = Zielname
                 * parts[2] = Nachricht
                 *
                 * Die 3 ist wichtig, damit eine Nachricht mit Leerzeichen
                 * zusammenbleibt.
                 */
                String[] parts = input.split(" ", 3);

                if (parts.length < 3) {
                    System.out.println("Benutzung: send <zielname> <nachricht>");
                    continue;
                }

                // Zielteilnehmer, z. B. "bob"
                String targetName = parts[1];

                // Eigentliche Chatnachricht, z. B. "Hallo Bob"
                String chatText = parts[2];

                /*
                 * Sucht den Zielteilnehmer in der Peer-Liste.
                 *
                 * Da die Peer-Liste jetzt dynamisch befüllt wird,
                 * ist der Zielknoten nur bekannt, wenn er sich
                 * vorher per HELLO gemeldet hat.
                 */
                Peer targetPeer = peers.get(targetName);

                /*
                 * Baut die Protokollnachricht im CHAT-Format.
                 *
                 * Format:
                 * CHAT|msgID|ttl|sender|empfänger|inhalt
                 *
                 * Beispiel:
                 * CHAT|xyz123|5|alice|bob|Hallo Bob
                 */
                String msgId = UUID.randomUUID().toString();
                int ttl = DEFAULT_CHAT_TTL;

                String protocolMessage = "CHAT|" + msgId + "|" + ttl + "|" + ownName + "|" + targetName + "|" + chatText;
                seenMessages.add(msgId);

                /*
                 * Wandelt die Protokollnachricht in Bytes um.
                 * UDP verschickt Bytes, keine Java-Strings.
                 */
                if (targetPeer != null) {
                    sendRaw(socket, targetPeer, protocolMessage);
                    System.out.println("Direkt gesendet an " + targetName + ": " + chatText);
                } else {
                    int sentCount = floodToNeighbors(socket, peers, protocolMessage, null);
                    if (sentCount == 0) {
                        System.out.println("Keine direkten Nachbarn bekannt. Nachricht konnte nicht gesendet werden.");
                    } else {
                        System.out.println("Ziel " + targetName + " ist nicht direkt bekannt. Nachricht an "
                                + sentCount + " Nachbar(n) geflutet.");
                    }
                }
                continue;
            }

            System.out.println("Unbekannter Befehl. Tippe 'help'.");
        }
    }

    /*
     * Verarbeitet eine eingehende Nachricht.
     *
     * Diese Methode wird sowohl vom Unicast-Receiver-Thread
     * als auch vom Broadcast-Receiver-Thread aufgerufen.
     *
     * Aktuell versteht das Programm vier Nachrichtentypen:
     * - HELLO:     Neuer Peer hat sich gemeldet
     * - HEARTBEAT: Bekannter Peer lebt noch
     * - BYE:       Peer hat sich sauber abgemeldet
     * - CHAT:      Textnachricht für diesen Knoten
     */
    private static void handleIncomingMessage(
            String message,
            String ownName,
            String ownIP,
            int ownPort,
            DatagramPacket packet,
            Map<String, Peer> peers,
            Map<String, Long> lastSeen,
            Set<String> seenMessages,
            DatagramSocket socket
    ) throws Exception {

        /*
         * Zerlegt die Nachricht anhand von "|".
         *
         * Die 6 bedeutet: maximal 6 Teile.
         * Dadurch bleibt der Chat-Inhalt zusammen,
         * auch wenn er selbst "|" enthält.
         */
        String[] parts = message.split("\\|", 6);

        /*
         * Prüft, ob die Nachricht mindestens 4 Teile hat.
         * Kürzere Nachrichten entsprechen nicht unserem Protokoll
         * und werden ignoriert.
         */
        if (parts.length < 4) {
            return;
        }

        // Nachrichtentyp: "HELLO", "HEARTBEAT", "BYE" oder "CHAT"
        String type = parts[0];

        /*
         * HELLO-Nachricht verarbeiten.
         *
         * Format:
         * HELLO|name|ip|port
         *
         * Beispiel:
         * HELLO|bob|192.168.1.7|9002
         *
         * Ein HELLO bedeutet: Ein Knoten ist neu gestartet
         * und macht sich im Netz bekannt.
         */
        // NEU — nur bei wirklich neuem Peer antworten:
        if (type.equals("HELLO")) {
            String senderName = parts[1];
            String senderIP   = parts[2];
            int    senderPort = Integer.parseInt(parts[3]);

            if (senderName.equals(ownName)) return;

            boolean isNew = !peers.containsKey(senderName); // NEU: vorher prüfen

            peers.put(senderName, new Peer(senderName, senderIP, senderPort));
            lastSeen.put(senderName, System.currentTimeMillis());

            if (isNew) {
                // Nur beim ersten Mal ausgeben und zurückgrüßen
                System.out.println("\n[Discovery] Neuer Peer: " + senderName
                        + " (" + senderIP + ":" + senderPort + ")");
                System.out.print("> ");

                String reply = "HELLO|" + ownName + "|" + ownIP + "|" + ownPort;
                byte[] replyData = reply.getBytes(StandardCharsets.UTF_8);
                socket.send(new DatagramPacket(
                        replyData, replyData.length,
                        InetAddress.getByName(senderIP), senderPort
                ));
            }
            // Wenn schon bekannt: still ignorieren, kein Reply → kein Loop

            return;
        }

        /*
         * HEARTBEAT-Nachricht verarbeiten.
         *
         * Format:
         * HEARTBEAT|name|ip|port
         *
         * Beispiel:
         * HEARTBEAT|bob|192.168.1.7|9002
         *
         * Ein HEARTBEAT bedeutet: Dieser Knoten ist noch aktiv.
         * Wir aktualisieren seinen Zeitstempel in lastSeen,
         * damit der Cleanup-Thread ihn nicht als offline markiert.
         */
        if (type.equals("HEARTBEAT")) {
            String senderName = parts[1];

            /*
             * Eigene Heartbeats ignorieren.
             */
            if (senderName.equals(ownName)) {
                return;
            }

            /*
             * Zeitstempel aktualisieren.
             *
             * System.currentTimeMillis() gibt die aktuelle Zeit
             * in Millisekunden seit dem 1. Januar 1970 zurück.
             * Das ist ein eindeutiger, stetig wachsender Wert,
             * der sich gut für Zeitvergleiche eignet.
             *
             * Falls der Peer noch nicht bekannt ist (z. B. weil wir
             * seinen initialen HELLO verpasst haben), tragen wir ihn nach.
             */
            if (!peers.containsKey(senderName)) {
                String senderIP   = parts[2];
                int    senderPort = Integer.parseInt(parts[3]);
                try {
                    peers.put(senderName, new Peer(senderName, senderIP, senderPort));
                    System.out.println("\n[Discovery] Peer per Heartbeat erkannt: "
                            + senderName);
                } catch (Exception e) {
                    System.err.println("Fehler beim Nachtragen des Peers: " + e.getMessage());
                }
            }

            lastSeen.put(senderName, System.currentTimeMillis());
            return;
        }

        /*
         * BYE-Nachricht verarbeiten.
         *
         * Format:
         * BYE|name|ip|port
         *
         * Beispiel:
         * BYE|bob|192.168.1.7|9002
         *
         * Ein BYE bedeutet: Dieser Knoten beendet sich bewusst.
         * Wir entfernen ihn sofort aus der Peer-Liste,
         * ohne auf den Timeout zu warten.
         */
        if (type.equals("BYE")) {
            String senderName = parts[1];

            if (senderName.equals(ownName)) {
                return;
            }

            peers.remove(senderName);
            lastSeen.remove(senderName);
            System.out.println("\n[Discovery] Peer hat sich abgemeldet: " + senderName);
            return;
        }

        /*
         * CHAT-Nachricht verarbeiten.
         */
        if (type.equals("CHAT")) {
            if (parts.length < 6) {
                System.out.println("\nUngültige CHAT-Nachricht: " + message);
                return;
            }

            String msgId = parts[1];
            int ttl = Integer.parseInt(parts[2]);
            String sender = parts[3];
            String receiver = parts[4];
            String content = parts[5];

            // 1. Duplikate erkennen
            if (seenMessages.contains(msgId)) {
                return;
            }

            seenMessages.add(msgId);

            // 2. Prüfen, ob die Nachricht für diesen Node ist
            if (receiver.equals(ownName)) {
                System.out.println("\nChatnachricht von " + sender + ": " + content);
                return;
            }

            // 3. TTL prüfen
            if (ttl <= 0) {
                System.out.println("\nNachricht verworfen, TTL abgelaufen. Ziel war: " + receiver);
                return;
            }

            // 4. TTL reduzieren
            int newTtl = ttl - 1;

            // 5. Prüfen, ob Empfänger direkt bekannt ist
            Peer targetPeer = peers.get(receiver);

            if (targetPeer != null) {
                String forwardedMessage = "CHAT|" + msgId + "|" + newTtl + "|" + sender + "|" + receiver + "|" + content;
                sendRaw(socket, targetPeer, forwardedMessage);
                System.out.println("\n[Forward] Nachricht für " + receiver + " direkt weitergeleitet. TTL: " + newTtl);
                return;
            }

            // 6. Wenn Ziel nicht direkt bekannt ist: Flooding an bekannte Peers
            String forwardedMessage = "CHAT|" + msgId + "|" + newTtl + "|" + sender + "|" + receiver + "|" + content;
            int sentCount = floodToNeighbors(socket, peers, forwardedMessage, packet);

            System.out.println("\n[Forward] Ziel " + receiver + " nicht direkt bekannt. Nachricht an "
                    + sentCount + " Nachbar(n) geflutet. TTL: " + newTtl);
            return;
        }

        /*
         * Falls die Nachricht keinem bekannten Typ entspricht,
         * wird sie als unbekannt ausgegeben.
         */
        System.out.println("\nUnbekannte Nachricht von "
                + packet.getAddress().getHostAddress()
                + ":" + packet.getPort()
                + " -> " + message);
    }

    private static Peer parsePeer(String raw) throws Exception {
        String[] nameAndEndpoint = raw.split("@", 2);
        if (nameAndEndpoint.length != 2) {
            throw new IllegalArgumentException("Ungueltiger Nachbar: " + raw
                    + " (erwartet: name@ip:port)");
        }

        String[] ipAndPort = nameAndEndpoint[1].split(":", 2);
        if (ipAndPort.length != 2) {
            throw new IllegalArgumentException("Ungueltiger Nachbar: " + raw
                    + " (erwartet: name@ip:port)");
        }

        return new Peer(nameAndEndpoint[0], ipAndPort[0], Integer.parseInt(ipAndPort[1]));
    }

    private static void sendRaw(DatagramSocket socket, Peer peer, String message) throws Exception {
        byte[] data = message.getBytes(StandardCharsets.UTF_8);
        DatagramPacket packet = new DatagramPacket(
                data,
                data.length,
                peer.address,
                peer.port
        );
        socket.send(packet);
    }

    private static int floodToNeighbors(
            DatagramSocket socket,
            Map<String, Peer> peers,
            String message,
            DatagramPacket incomingPacket
    ) throws Exception {
        int sentCount = 0;

        for (Peer peer : peers.values()) {
            if (incomingPacket != null && isSameEndpoint(peer, incomingPacket)) {
                continue;
            }

            sendRaw(socket, peer, message);
            sentCount++;
        }

        return sentCount;
    }

    private static boolean isSameEndpoint(Peer peer, DatagramPacket packet) {
        return peer.address.equals(packet.getAddress()) && peer.port == packet.getPort();
    }

    /*
     * Gibt alle aktuell bekannten Teilnehmer aus.
     *
     * Da peers eine ConcurrentHashMap ist,
     * ist dieser Aufruf auch aus dem Hauptthread heraus sicher,
     * selbst wenn der Receiver-Thread gleichzeitig Peers einträgt.
     */
    private static void printPeers(Map<String, Peer> peers) {
        if (peers.isEmpty()) {
            System.out.println("Keine bekannten Teilnehmer.");
            System.out.println("Tipp: Andere Knoten müssen gestartet sein und im selben Netz liegen.");
            return;
        }
        System.out.println("Bekannte Teilnehmer:");
        for (Peer peer : peers.values()) {
            System.out.println("  - " + peer);
        }
    }

    /*
     * Gibt die verfügbaren Konsolenbefehle aus.
     */
    private static void printHelp() {
        System.out.println("Befehle:");
        System.out.println("  peers                       – Teilnehmerliste anzeigen");
        System.out.println("  send <zielname> <nachricht> – Nachricht senden");
        System.out.println("  exit                        – Node sauber beenden");
    }
}
