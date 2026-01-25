import { useState, useEffect, useRef } from 'react'
import { BarChart, Bar, XAxis, YAxis, CartesianGrid, Tooltip, ResponsiveContainer, Cell } from 'recharts'
import { Client } from '@stomp/stompjs'
import SockJS from 'sockjs-client'

// Color palette for bars
const COLORS = ['#3B82F6', '#10B981', '#F59E0B', '#EF4444', '#8B5CF6']

function App() {
  const [chartData, setChartData] = useState([])
  const [isConnected, setIsConnected] = useState(false)
  const stompClientRef = useRef(null)

  useEffect(() => {
    // Create STOMP client with SockJS
    const client = new Client({
      // Use SockJS as the WebSocket factory
      webSocketFactory: () => new SockJS('http://localhost:9090/ws'),
      
      // Reconnect settings
      reconnectDelay: 5000,
      heartbeatIncoming: 4000,
      heartbeatOutgoing: 4000,

      // Debug logging (can be disabled in production)
      debug: (str) => {
        console.log('[STOMP]', str)
      },

      onConnect: () => {
        console.log('✅ Connected to WebSocket')
        setIsConnected(true)

        // Subscribe to the stats topic
        const subscription = client.subscribe('/topic/stats', (message) => {
          try {
            console.log('📨 Raw message received:', message.body)
            const data = JSON.parse(message.body)
            console.log('📊 Parsed data:', data)
            
            // Check if data is empty or invalid
            if (!data || typeof data !== 'object' || Object.keys(data).length === 0) {
              console.warn('⚠️ Received empty or invalid data')
              return
            }

            // Transform Map/Object to Recharts format
            // e.g., {"en.wikipedia.org": 10} -> [{name: "en", value: 10}]
            const transformed = Object.entries(data)
              .map(([wiki, count]) => ({
                // Extract language code from wiki domain (e.g., "en.wikipedia.org" -> "en")
                name: wiki.split('.')[0],
                fullName: wiki,
                value: Number(count) // Ensure it's a number
              }))
              // Sort by value descending and take top 5
              .sort((a, b) => b.value - a.value)
              .slice(0, 5)

            console.log('📈 Transformed chart data:', transformed)
            setChartData(transformed)
          } catch (error) {
            console.error('❌ Error parsing message:', error)
            console.error('Raw message body:', message.body)
          }
        })
        
        console.log('📡 Subscribed to /topic/stats, subscription ID:', subscription.id)
      },

      onDisconnect: () => {
        console.log('❌ Disconnected from WebSocket')
        setIsConnected(false)
      },

      onStompError: (frame) => {
        console.error('❌ STOMP error:', frame.headers['message'])
        console.error('Details:', frame.body)
        setIsConnected(false)
      },

      onWebSocketError: (event) => {
        console.error('❌ WebSocket error:', event)
        console.error('This might be a CORS issue. Check backend CORS configuration.')
        setIsConnected(false)
      }
    })

    // Activate the connection
    console.log('🔄 Attempting to connect to http://localhost:9090/ws')
    client.activate()
    stompClientRef.current = client

    // Cleanup on unmount
    return () => {
      if (stompClientRef.current) {
        stompClientRef.current.deactivate()
      }
    }
  }, [])

  // Custom tooltip for the chart
  const CustomTooltip = ({ active, payload }) => {
    if (active && payload && payload.length) {
      return (
        <div className="bg-gray-800 border border-gray-600 rounded-lg p-3 shadow-lg">
          <p className="text-gray-300 text-sm">{payload[0].payload.fullName}</p>
          <p className="text-white font-bold text-lg">
            {payload[0].value} <span className="text-gray-400 text-sm">edits/sec</span>
          </p>
        </div>
      )
    }
    return null
  }

  return (
    <div className="min-h-screen bg-gray-900 text-white flex flex-col">
      {/* Header */}
      <header className="p-6 flex justify-between items-center border-b border-gray-800">
        <h1 className="text-3xl md:text-4xl font-bold bg-gradient-to-r from-blue-400 to-purple-500 bg-clip-text text-transparent">
          Global Wikipedia Velocity
        </h1>
        
        {/* Connection Status Indicator */}
        <div className="flex items-center gap-2">
          <div 
            className={`w-3 h-3 rounded-full ${isConnected ? 'bg-green-500' : 'bg-red-500'} animate-pulse`}
          />
          <span className="text-sm text-gray-400">
            {isConnected ? 'Connected' : 'Disconnected'}
          </span>
        </div>
      </header>

      {/* Main Content */}
      <main className="flex-1 p-6 flex flex-col items-center justify-center">
        {chartData.length > 0 ? (
          <div className="w-full max-w-4xl h-[400px]">
            <h2 className="text-xl text-gray-400 text-center mb-4">
              Top 5 Active Wikis (Edits per Second)
            </h2>
            <ResponsiveContainer width="100%" height="100%">
              <BarChart
                data={chartData}
                layout="vertical"
                margin={{ top: 20, right: 30, left: 60, bottom: 20 }}
              >
                <CartesianGrid strokeDasharray="3 3" stroke="#374151" />
                <XAxis 
                  type="number" 
                  stroke="#9CA3AF"
                  tickLine={false}
                />
                <YAxis 
                  type="category" 
                  dataKey="name" 
                  stroke="#9CA3AF"
                  tickLine={false}
                  width={50}
                />
                <Tooltip content={<CustomTooltip />} cursor={{ fill: 'rgba(55, 65, 81, 0.5)' }} />
                <Bar dataKey="value" radius={[0, 4, 4, 0]}>
                  {chartData.map((entry, index) => (
                    <Cell key={`cell-${index}`} fill={COLORS[index % COLORS.length]} />
                  ))}
                </Bar>
              </BarChart>
            </ResponsiveContainer>
          </div>
        ) : (
          <div className="text-center">
            <div className="animate-spin rounded-full h-12 w-12 border-t-2 border-b-2 border-blue-500 mx-auto mb-4"></div>
            <p className="text-gray-400 text-lg mb-2">
              {isConnected ? 'Waiting for data...' : 'Connecting to server...'}
            </p>
            {!isConnected && (
              <p className="text-gray-500 text-sm">
                Check browser console for connection details
              </p>
            )}
          </div>
        )}
      </main>

      {/* Footer */}
      <footer className="p-4 text-center text-gray-500 text-sm border-t border-gray-800">
        WikiStream Dashboard • Real-time Wikipedia Edit Visualization
      </footer>
    </div>
  )
}

export default App
