using System.Text;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Data;
using System.Windows.Documents;
using System.Windows.Input;
using System.Windows.Media;
using System.Windows.Media.Imaging;
using System.Windows.Navigation;
using System.Windows.Shapes;

namespace DurofixTookKit
{
    public partial class MainWindow : Window
    {
        public MainWindow()
        {
            InitializeComponent();
        }


         private async void ConnectController_Click(object sender, RoutedEventArgs e)
    {
        if (DataContext is not MainViewModel { SelectedSession: { } session })
            return;

        try
        {
            await session.StartAsync(CancellationToken.None);
        }
        catch (Exception exception)
        {
            MessageBox.Show(
                this,
                exception.Message,
                $"Connect {session.Endpoint}",
                MessageBoxButton.OK,
                MessageBoxImage.Error);
        }
    }


        private async void DisconnectController_Click(object sender, RoutedEventArgs e)
    {
        if (DataContext is not MainViewModel { SelectedSession: { } session })
            return;

        try
        {
            await session.StopAsync(CancellationToken.None);
        }
        catch (Exception exception)
        {
            MessageBox.Show(
                this,
                exception.Message,
                $"Disconnect {session.Endpoint}",
                MessageBoxButton.OK,
                MessageBoxImage.Error);
        }
    }




    }
}